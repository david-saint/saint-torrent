package downloader

import (
	"context"
	"crypto/sha1"
	"errors"
	"fmt"
	"net"
	"os"
	"runtime"
	"sainttorrent/pkg/logging"
	"sainttorrent/pkg/storage"
	"sync"
	"sync/atomic"
	"time"
)

// verifyGate bounds how many piece hash checks run concurrently across all sessions,
// so background verification saturates available cores without thrashing the disk.
var verifyGate = make(chan struct{}, max(1, runtime.GOMAXPROCS(0)))

// pausedVerifyGate serialises the rechecks of paused sessions. Nobody is waiting on
// a paused torrent's pieces, so its recheck is background work: running them one at
// a time keeps a slow disk from being split between streams the user is not
// watching, and keeps them off the gate that active sessions share.
var pausedVerifyGate = make(chan struct{}, 1)

// pausedQueuePoll is how often a recheck waiting for a verification slot re-reads
// its session's paused flag. The pause-state channel wakes the wait on the
// transition itself, so this is only the fallback for a flag that changed without
// closing that channel.
const pausedQueuePoll = 250 * time.Millisecond

// liveTransfers counts the sessions currently receiving payload at or above
// liveTransferThreshold. A paused session's recheck yields to them between pieces
// so a disk shared between the recheck and a live download serves the download
// first; with no live transfer the recheck runs flat out.
var liveTransfers atomic.Int32

const liveTransferThreshold = 512 * 1024 // bytes per second

// liveTransferPoll is how often a yielding recheck re-reads the live-transfer
// gauge, so it resumes hashing shortly after the last live transfer stops instead
// of sitting out a wait sized for a transfer that is already over.
const liveTransferPoll = 250 * time.Millisecond

// pausedRecheckYield waits between two pieces of a paused recheck while a live
// transfer is running. The wait is twice the time the piece just took to read and
// hash, so the recheck takes at most a third of the disk and the share scales with
// the disk rather than with a fixed rate. It ends early once the gauge reaches zero,
// because the disk it was making room for is free again. Tests replace it.
var pausedRecheckYield = func(ctx context.Context, d time.Duration) {
	if d <= 0 {
		return
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	poll := time.NewTicker(liveTransferPoll)
	defer poll.Stop()
	for {
		select {
		case <-timer.C:
			return
		case <-poll.C:
			if liveTransfers.Load() == 0 {
				return
			}
		case <-ctx.Done():
			return
		}
	}
}

func (s *Session) logSessionEvent(level logging.Level, event string, fields ...logging.Field) {
	if !logging.EnabledFor(level) {
		return
	}
	s.mu.RLock()
	infoHash, name := s.logIdentityLocked()
	s.mu.RUnlock()
	base := []logging.Field{
		logging.String("info_hash", infoHash),
		logging.String("name", name),
	}
	base = append(base, fields...)
	logging.Log(level, event, base...)
}

// pieceWriteJob is a completed piece handed off to the async hash/write pool.
type pieceWriteJob struct {
	index int64
	hash  [20]byte
	data  []byte
	// pieceBuf, when non-nil, is the pooled buffer backing data. The worker returns
	// it to the session's piece-buffer pool once the piece is hashed and written, so
	// the per-piece assembly allocation becomes buffer reuse. Peer and webseed
	// pieces are both assembled into buffers from getPieceBuf; it is nil only when
	// data is not pooled (tests that build jobs by hand).
	pieceBuf *[]byte
	// conn is the connection of the peer that supplied the piece. If the assembled
	// data fails the SHA-1 check the worker closes it, dropping the misbehaving peer
	// (its read loop unblocks and exits) — the decoupled equivalent of the old inline
	// disconnect-on-corruption.
	conn net.Conn
	// source identifies that connection for hash-failure strikes against its host
	// (see strikePieceSourceLocked); nil for webseed pieces.
	source                  *pieceSource
	result                  chan<- pieceWriteResult
	recoverableStorageError bool
	// endgame is true when this job is a redundant endgame copy (#8). A corrupt
	// or failed redundant copy must not reset the owning peer's PieceDownloading
	// state back to PieceEmpty.
	endgame bool
}

type pieceWriteStatus int

const (
	pieceWriteSkipped pieceWriteStatus = iota
	pieceWriteCompleted
	pieceWriteHashFailed
	pieceWriteStorageFailed
)

type pieceWriteResult struct {
	status pieceWriteStatus
	err    error
}

func (job pieceWriteJob) sendResult(status pieceWriteStatus, err error) {
	if job.result == nil {
		return
	}
	select {
	case job.result <- pieceWriteResult{status: status, err: err}:
	default:
	}
}

// pieceWriteQueueDepth bounds how many completed-piece buffers wait in the channel
// for the write pool. Once it is full, submitting blocks the peer goroutine, which
// stops reading its socket, so disk backpressure reaches the peer. That does not
// cap memory by itself: each peer goroutine blocked on the send still holds its
// assembled piece (plus its open pieces, see peerOpenPieceBytesCap), so completed
// pieces in flight are bounded by queue + workers + blocked connections, not by 8.
const pieceWriteQueueDepth = 8

// ensurePieceWritePool lazily starts the background hash/write workers. Idempotent.
func (s *Session) ensurePieceWritePool() {
	s.pieceWriteOnce.Do(func() {
		s.pieceWriteCh = make(chan pieceWriteJob, pieceWriteQueueDepth)
		workers := max(1, runtime.GOMAXPROCS(0))
		for range workers {
			go s.pieceWriteWorker()
		}
	})
}

func (s *Session) pieceWriteWorker() {
	defer s.crashGuard("piece_write")()
	for {
		select {
		case <-s.ctx.Done():
			return
		case job := <-s.pieceWriteCh:
			s.processCompletedPiece(job)
		}
	}
}

// processCompletedPiece verifies, writes, and records a completed piece off the peer
// read loop. On a hash mismatch it returns the piece to the pool and disconnects the
// feeding peer; on a storage repair it resets progress; otherwise it marks the piece
// complete (which persists fast-resume state and advertises Have).
func (s *Session) processCompletedPiece(job pieceWriteJob) {
	// Return the pooled assembly buffer once the piece is verified and written,
	// unless ownership was transferred to the hot-piece read cache.
	pieceBuf := job.pieceBuf
	defer func() {
		if pieceBuf != nil {
			s.putPieceBuf(pieceBuf)
		}
	}()

	// Drop the write if the session is shutting down: the piece will be re-fetched on
	// the next run, and a late state persist must not resurrect a .state file a remove
	// is deleting. Also drop a piece already completed by another peer (#8 endgame
	// produces redundant copies) so we don't re-write storage or re-announce Have.
	s.mu.RLock()
	closed := s.closing || s.closed
	alreadyDone := job.index >= 0 && job.index < int64(len(s.PieceStates)) &&
		s.PieceStates[job.index] == PieceCompleted
	s.mu.RUnlock()
	if closed || alreadyDone {
		job.sendResult(pieceWriteSkipped, nil)
		return
	}

	if sha1.Sum(job.data) != job.hash {
		verifyErr := fmt.Errorf("piece %d failed hash verification", job.index)
		s.mu.Lock()
		s.lastErr = verifyErr
		if !job.endgame && job.index >= 0 && job.index < int64(len(s.PieceStates)) && s.PieceStates[job.index] == PieceDownloading {
			s.setPieceStateLocked(int(job.index), PieceEmpty)
		}
		// Closing the connection alone let the peer reconnect at once and do it
		// again; a repeat offender is banned, and its other connections go too.
		banned := s.strikePieceSourceLocked(job.source, time.Now())
		if banned {
			s.closeHostConnsLocked(job.source.host)
		}
		s.mu.Unlock()
		if job.conn != nil {
			_ = job.conn.Close()
		}
		s.logSessionEvent(logging.LevelWarn, "piece_verification_failed",
			logging.Int64("piece", job.index),
			logging.Err(verifyErr),
		)
		if banned {
			s.logSessionEvent(logging.LevelWarn, "peer_banned",
				logging.String("host", job.source.host),
				logging.Duration("duration", peerBanDuration),
			)
		}
		job.sendResult(pieceWriteHashFailed, verifyErr)
		return
	}

	err := s.Storage.WriteBlock(job.index, 0, job.data)
	switch {
	case err == nil:
		// Keep freshly verified bytes in the bounded hot-piece cache before
		// advertising Have so immediate upload requests from leechers hit RAM
		// instead of issuing random 16 KiB preads against the download volume.
		if pieceBuf != nil {
			s.mu.RLock()
			closing := s.closing || s.closed
			s.mu.RUnlock()
			if !closing && hotPieces.put(s, job.index, job.data, pieceBuf) {
				pieceBuf = nil
				s.mu.RLock()
				closedAfterPut := s.closing || s.closed
				s.mu.RUnlock()
				if closedAfterPut {
					hotPieces.purgeSession(s.hotCacheID)
				}
			}
		}
		s.markPieceCompleted(job.index)
		s.logSessionEvent(logging.LevelDebug, "piece_verified",
			logging.Int64("piece", job.index),
			logging.Int("bytes", len(job.data)),
		)
		job.sendResult(pieceWriteCompleted, nil)
	case errors.Is(err, storage.ErrFileRepaired):
		s.mu.Lock()
		s.lastErr = fmt.Errorf("download file was missing or resized; recreated target file")
		s.mu.Unlock()
		s.resetProgressAfterStorageRepair(job.index)
		s.logSessionEvent(logging.LevelWarn, "piece_storage_repaired",
			logging.Int64("piece", job.index),
			logging.Err(err),
		)
		job.sendResult(pieceWriteCompleted, nil)
	case errors.Is(err, storage.ErrStorageClosed):
		// Session is tearing down; nothing to record.
		job.sendResult(pieceWriteSkipped, err)
		return
	default:
		s.mu.Lock()
		s.lastErr = err
		if !job.recoverableStorageError {
			s.statusErr = err
		}
		if !job.endgame && job.index >= 0 && job.index < int64(len(s.PieceStates)) && s.PieceStates[job.index] == PieceDownloading {
			s.setPieceStateLocked(int(job.index), PieceEmpty)
		}
		s.broadcastPieceWaitersLocked()
		s.mu.Unlock()
		s.logSessionEvent(logging.LevelError, "piece_storage_failed",
			logging.Int64("piece", job.index),
			logging.Err(err),
		)
		job.sendResult(pieceWriteStorageFailed, err)
	}
}

// loadResumeState restores durable verified pieces immediately. Legacy hints and
// pieces overlapping changed files remain unavailable until background hashing.
func (s *Session) loadResumeState() {
	s.mu.RLock()
	st := s.Storage
	hasPieces := len(s.Torrent.PieceHashes) > 0
	s.mu.RUnlock()
	if st == nil || !hasPieces {
		return
	}
	resume, err := readResumeState(st, s.Torrent.InfoHash, s.Torrent.PieceHashes)
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.Storage != st {
		return
	}
	s.applyResumeStateLocked(resume, err)
}

// readResumeState reads the checkpoint of the torrent with this info hash from
// st. It opens the .state file and every payload file, so callers run it
// without s.mu: under the lock it stalled every peer loop and the UI for as
// long as that took. Fresh zero-filled payloads are matched against the supplied
// piece hashes without reading the files.
func readResumeState(st storage.Storage, infoHash [20]byte, pieceHashes [][20]byte) (storage.ResumeState, error) {
	hash := fmt.Sprintf("%x", infoHash)
	var resume storage.ResumeState
	var err error
	if checkpoint, ok := st.(storage.ResumeStorage); ok {
		resume, err = checkpoint.LoadResumeState(hash)
	} else {
		resume.Recheck, err = st.LoadState(hash)
	}
	if !resume.FreshEmpty || !errors.Is(err, os.ErrNotExist) {
		return resume, err
	}
	var zeros [32 * 1024]byte
	zeroHashes := make(map[int64][sha1.Size]byte, 2)
	for idx, expected := range pieceHashes {
		length := st.PieceLength(int64(idx))
		if length <= 0 {
			continue
		}
		zeroHash, cached := zeroHashes[length]
		if !cached {
			hasher := sha1.New()
			for remaining := length; remaining > 0; {
				chunk := min(remaining, int64(len(zeros)))
				_, _ = hasher.Write(zeros[:chunk])
				remaining -= chunk
			}
			zeroHash = [sha1.Size]byte(hasher.Sum(nil))
			zeroHashes[length] = zeroHash
		}
		if expected == zeroHash {
			resume.Verified = append(resume.Verified, idx)
		}
	}
	return resume, nil
}

// applyResumeStateLocked installs what readResumeState read from s.Storage:
// verified pieces become available at once, the rest wait for background
// hashing. Caller holds s.mu.
func (s *Session) applyResumeStateLocked(resume storage.ResumeState, err error) {
	if s.Storage == nil || len(s.Torrent.PieceHashes) == 0 {
		return
	}
	s.PieceStates = make([]PieceState, len(s.Torrent.PieceHashes))
	s.verifyFullScan = false
	s.verifyStarted = false
	s.verifyCheckedBytes = 0
	s.verifyTotalBytes = 0
	s.verifyStartTime = time.Time{}
	if err != nil {
		s.verifyFullScan = true
	} else {
		for _, idx := range resume.Verified {
			if idx >= 0 && idx < len(s.PieceStates) {
				s.PieceStates[idx] = PieceCompleted
			}
		}
		for _, idx := range resume.Recheck {
			if idx >= 0 && idx < len(s.PieceStates) {
				s.PieceStates[idx] = PieceUnverified
			}
		}
	}
	// A forced recheck re-hashes what the checkpoint claims. Without a checkpoint
	// there is nothing to distrust, so the opportunistic full scan still adopts
	// whatever is on disk while leaving every piece downloadable — marking a fresh
	// torrent's pieces unverified would hide them from the picker until the hasher
	// has rejected each one.
	if s.verifyOnStartup && err == nil && !resume.FreshEmpty {
		s.verifyFullScan = false
		for idx, state := range s.PieceStates {
			if state == PieceCompleted {
				s.PieceStates[idx] = PieceUnverified
			}
		}
	}
	// Pieces lying entirely in pad files are zeros: complete from the start, and
	// never rechecked, since nothing on disk backs them.
	s.markPadPiecesCompleteLocked()
	for idx, state := range s.PieceStates {
		// A full scan checks every piece not already complete (see
		// runVerification), so only those count towards its progress.
		if (s.verifyFullScan && state != PieceCompleted) || state == PieceUnverified {
			s.verifyTotalBytes += s.Storage.PieceLength(int64(idx))
		}
	}
	s.recomputeNeededLocked()
	s.recomputeStatsLocked()
	s.verifying = s.verifyTotalBytes > 0
	if s.verifying {
		s.verifyDone = make(chan struct{})
	} else {
		s.verifyDone = nil
	}
}

// maybeStartVerification launches the background verification goroutine exactly once.
// Idempotent; safe to call from Start() for both restored and freshly added torrents.
// A quarantined session is not verified until it is resumed: reading its storage or
// hashing its pieces may be what crashed the last run.
func (s *Session) maybeStartVerification() {
	s.mu.Lock()
	if !s.verifying || s.verifyStarted || s.closed || s.quarantined {
		s.mu.Unlock()
		return
	}
	s.verifyStarted = true
	ctx := s.ctx
	s.mu.Unlock()

	// Deliberately NOT tracked by s.wg: a VerifyPiece read can block on slow I/O, and
	// Close()/RemoveSession() must never wait on it. The goroutine stops promptly on ctx
	// cancel (checked between pieces) and never mutates a closed session's state.
	go s.verifyResume(ctx)
}

// acquireVerifySlot takes a verification slot for this session and returns the
// function that gives it back. Active sessions share the core-bounded gate. A
// paused session's recheck is background work and waits for the single paused slot
// instead. A pause or resume that lands while the recheck is still queued moves it
// to the other gate, including one that lands between offering a slot and being
// handed it — so a resumed torrent never holds the paused slot other rechecks are
// queued for, and a paused one never holds a slot an active check needs.
// ok is false when ctx ended first.
func (s *Session) acquireVerifySlot(ctx context.Context) (release func(), ok bool) {
	defer func() {
		s.mu.Lock()
		s.verifyQueued = false
		s.mu.Unlock()
	}()
	ticker := time.NewTicker(pausedQueuePoll)
	defer ticker.Stop()
	for {
		s.mu.Lock()
		paused := s.paused
		pauseChanged := s.pauseStateCh
		s.verifyQueued = paused
		s.mu.Unlock()

		gate := verifyGate
		if paused {
			gate = pausedVerifyGate
		}
		select {
		case gate <- struct{}{}:
			s.mu.RLock()
			stillPaused := s.paused
			s.mu.RUnlock()
			if stillPaused == paused {
				return func() { <-gate }, true
			}
			// The state this slot was taken for is gone: hand it back and wait on
			// the gate the session now belongs to.
			<-gate
		case <-pauseChanged:
		case <-ticker.C:
		case <-ctx.Done():
			return nil, false
		}
	}
}

// verifyResume hash-checks the pieces flagged by loadResumeState. On success a piece
// becomes PieceCompleted (now advertisable and seedable); on failure it returns to
// PieceEmpty so the downloader re-fetches it.
func (s *Session) verifyResume(ctx context.Context) {
	defer s.crashGuard("verify")()
	if s.runVerification(ctx) {
		s.finishVerify()
	}
	// If cancelled mid-way the session is shutting down; WaitVerified wakes on ctx.
}

func (s *Session) runVerification(ctx context.Context) bool {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return false
	}
	if s.Storage == nil || !s.verifying {
		s.mu.Unlock()
		return true
	}
	st := s.Storage
	pieceHashes := append([][20]byte(nil), s.Torrent.PieceHashes...)
	fullScan := s.verifyFullScan
	toCheck := make([]int, 0, len(s.PieceStates))
	for i, state := range s.PieceStates {
		if fullScan {
			if state == PieceEmpty {
				toCheck = append(toCheck, i)
			}
		} else if state == PieceUnverified {
			toCheck = append(toCheck, i)
		}
	}
	s.mu.Unlock()
	if len(toCheck) == 0 {
		return true
	}
	s.logSessionEvent(logging.LevelInfo, "resume_verification_started",
		logging.Int("pieces", len(toCheck)),
		logging.Bool("full_scan", fullScan),
	)
	verified := 0
	failed := 0

	// Take one verification slot for this session, bounding concurrent hashing across all
	// sessions. Acquisition is cancellable, and the slot is reclaimed by Close() even if a
	// VerifyPiece read is wedged on slow I/O — so a closed session can never permanently
	// consume verification capacity.
	slot, ok := s.acquireVerifySlot(ctx)
	if !ok {
		return false
	}
	var relOnce sync.Once
	release := func() { relOnce.Do(slot) }
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		release()
		return false
	}
	s.verifyGateRelease = release
	s.verifyStartTime = time.Now()
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		s.verifyGateRelease = nil
		s.mu.Unlock()
		release()
	}()
	defer s.crashGuard("verify")() // after the s.mu-taking cleanup above

	for _, idx := range toCheck {
		select {
		case <-ctx.Done():
			return false
		default:
		}

		if fullScan {
			s.mu.RLock()
			closed := s.closed || s.Storage != st || idx >= len(s.PieceStates)
			alreadyClaimed := !closed && s.PieceStates[idx] != PieceEmpty
			s.mu.RUnlock()
			if closed {
				return false
			}
			if alreadyClaimed {
				s.mu.Lock()
				if s.closed || s.Storage != st || idx >= len(s.PieceStates) {
					s.mu.Unlock()
					return false
				}
				s.verifyCheckedBytes += st.PieceLength(int64(idx))
				s.mu.Unlock()
				continue
			}
		}

		pieceStart := time.Now()
		ok, verifyErr := st.VerifyPiece(int64(idx), pieceHashes[idx])
		pieceTime := time.Since(pieceStart)

		s.mu.Lock()
		if s.closed || s.Storage != st || idx >= len(s.PieceStates) {
			s.mu.Unlock()
			return false
		}
		paused := s.paused
		s.verifyCheckedBytes += st.PieceLength(int64(idx))
		var nowCompleted bool
		if fullScan {
			// Adopt only positively-verified pieces, and only if the downloader has not
			// already claimed the slot in the meantime.
			if verifyErr == nil && ok && s.PieceStates[idx] == PieceEmpty {
				s.setPieceStateLocked(idx, PieceCompleted)
				nowCompleted = true
			}
		} else if s.PieceStates[idx] == PieceUnverified {
			if verifyErr == nil && ok {
				s.setPieceStateLocked(idx, PieceCompleted)
				nowCompleted = true
			} else {
				// Resume data was wrong: return the piece to the pool for re-download.
				s.setPieceStateLocked(idx, PieceEmpty)
				failed++
			}
		}
		if nowCompleted {
			s.signalPieceWaitersLocked(int64(idx))
			verified++
			s.stateDirty = true
		}
		s.mu.Unlock()

		if nowCompleted {
			s.broadcastHave(uint32(idx))
		} else if !fullScan && (verifyErr != nil || !ok) {
			s.logSessionEvent(logging.LevelWarn, "resume_piece_verification_failed",
				logging.Int("piece", idx),
				logging.Bool("hash_ok", ok),
				logging.Err(verifyErr),
			)
		}
		if paused && liveTransfers.Load() > 0 {
			pausedRecheckYield(ctx, 2*pieceTime)
		}
	}
	s.logSessionEvent(logging.LevelInfo, "resume_verification_finished",
		logging.Int("pieces", len(toCheck)),
		logging.Int("verified", verified),
		logging.Int("failed", failed),
		logging.Bool("full_scan", fullScan),
	)
	return true
}

// finishVerify clears the verifying flag, persists the verified piece set, fires the
// completion announce if the torrent is now done, and wakes WaitVerified callers.
func (s *Session) finishVerify() {
	s.mu.Lock()
	if !s.verifying {
		s.mu.Unlock()
		return
	}
	s.verifying = false
	s.verifyFullScan = false
	// Verification settled the piece states: re-derive the episode plan.
	seqChanged := s.recomputeSequenceLocked()
	onStateChange := s.OnStateChange
	// Skip the state write if the session is closing so a late finish can't resurrect a
	// .state file that RemoveSession is deleting.
	if !s.closing && !s.closed {
		s.stateDirty = true
	}

	var completedNow bool
	if !s.completedAnnounced && !s.metadataMode && s.Storage != nil {
		stats := s.completionStatsLocked()
		if stats.completedTotalBytes == stats.totalBytes && stats.totalBytes > 0 {
			s.completedAnnounced = true
			s.queueTrackerEventLocked("completed")
			completedNow = true
		}
	}
	done := s.verifyDone
	s.verifyDone = nil
	s.mu.Unlock()

	s.flushState()
	if seqChanged && onStateChange != nil {
		onStateChange()
	}

	if completedNow {
		select {
		case s.resumeCh <- struct{}{}:
		default:
		}
	}
	if done != nil {
		close(done)
	}
}

// IsVerifying reports whether background fast-resume verification is still pending.
func (s *Session) IsVerifying() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.verifying
}

// WaitVerified blocks until background verification finishes or the session is closed.
// Intended for tests and the headless benchmark path.
func (s *Session) WaitVerified() {
	s.mu.RLock()
	done := s.verifyDone
	verifying := s.verifying
	ctx := s.ctx
	s.mu.RUnlock()
	if !verifying || done == nil {
		return
	}
	select {
	case <-done:
	case <-ctx.Done():
	}
}

// stateHintPersistInterval bounds how often an actively downloading session
// writes a non-durable fast-resume hint to disk, avoiding 1 Hz temp-file and
// rename metadata churn on slow external volumes. Quiescent durable checkpoints
// (pause, completion, verification finish, shutdown) still flush immediately,
// and deferred durable checkpoints still retry on every 1 s tick.
var stateHintPersistInterval = 5 * time.Second

// statePersistLoop runs in a dedicated background goroutine, checking for dirty state
// and flushing it to disk periodically.
func (s *Session) statePersistLoop() {
	defer s.wg.Done()
	defer s.crashGuard("state_persist")()
	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()

	var lastHintFlush time.Time
	for {
		select {
		case <-s.ctx.Done():
			s.flushState()
			return
		case <-s.stateFlushCh:
			s.flushState()
			lastHintFlush = time.Now()
		case <-ticker.C:
			if s.shouldFlushOnTick(lastHintFlush) {
				s.flushState()
				lastHintFlush = time.Now()
			}
			s.writeBehind()
		}
	}
}

func (s *Session) shouldFlushOnTick(lastHintFlush time.Time) bool {
	s.mu.RLock()
	if s.Storage == nil || !s.stateDirty {
		s.mu.RUnlock()
		return false
	}
	quiescent := !s.verifying && (s.isCompletedLocked() || s.paused || s.closing)
	s.mu.RUnlock()
	if quiescent {
		return true
	}
	return lastHintFlush.IsZero() || time.Since(lastHintFlush) >= stateHintPersistInterval
}

// writeBehind lets the storage push out what was written since the last tick.
// Scattered piece writes otherwise sit in the page cache until the kernel's
// delayed-write timer, and the backlog they build up is what a later durable
// checkpoint, or the exit, has to wait for. It never waits on the disk.
func (s *Session) writeBehind() {
	s.mu.RLock()
	st := s.Storage
	s.mu.RUnlock()
	if wb, ok := st.(storage.WriteBehinder); ok {
		wb.WriteBehind()
	}
}

// requestStateFlush asks the persistence goroutine to flush now. It never blocks
// and never performs I/O, so a caller on the UI goroutine (pause) cannot stall
// behind a file sync.
func (s *Session) requestStateFlush() {
	select {
	case s.stateFlushCh <- struct{}{}:
	default:
	}
}

// flushState snapshots the current fast-resume completed pieces set under s.mu and
// calls s.Storage.SaveState off-lock to serialize and write to disk, ensuring that
// heavy JSON marshaling and slow filesystem I/O do not block peer loops or reads.
func (s *Session) flushState() {
	s.flushMu.Lock()
	defer s.flushMu.Unlock()

	s.mu.Lock()
	if s.Storage == nil || !s.stateDirty {
		s.mu.Unlock()
		return
	}
	infoHashHex := fmt.Sprintf("%x", s.Torrent.InfoHash)
	var completed, unverified []int
	for i, state := range s.PieceStates {
		if state == PieceCompleted {
			completed = append(completed, i)
		}
		if state == PieceUnverified {
			unverified = append(unverified, i)
		}
	}
	// A durable checkpoint costs a flush of every file written since the last one,
	// so it is taken only when the session is quiescent: completed, paused, or
	// shutting down. Verification is still in flight until it finishes, and the
	// hint it would replace already carries the previous checkpoint forward.
	durable := !s.verifying && (s.isCompletedLocked() || s.paused || s.closing)

	s.stateDirty = false
	closed := s.closed
	st := s.Storage
	s.mu.Unlock()

	var err error
	if checkpoint, ok := st.(storage.ResumeStorage); ok {
		err = checkpoint.SaveResumeState(infoHashHex, completed, unverified, durable)
	} else {
		err = st.SaveState(infoHashHex, append(completed, unverified...))
	}
	if errors.Is(err, storage.ErrCheckpointDeferred) {
		// A hint was saved; the checkpoint waits for the flush helper to get the
		// data out. Retry it on a later tick, unless this was the last chance.
		s.mu.Lock()
		if !s.closing && !s.closed {
			s.stateDirty = true
		}
		s.mu.Unlock()
		err = nil
	}
	if err != nil {
		if err == storage.ErrStorageClosed && closed {
			return
		}
		s.mu.Lock()
		s.stateDirty = true // Retry on next tick
		stateErr := fmt.Errorf("failed to save fast-resume state: %w", err)
		s.lastErr = stateErr
		s.statusErr = stateErr
		s.statePersistErr = stateErr
		// Wake any blocked readers so they observe the new statusErr rather than
		// sleeping until the next unrelated state change.
		s.broadcastPieceWaitersLocked()
		s.mu.Unlock()
		return
	}
	// A persist failure that has since resolved must not leave the torrent showing
	// Error forever; an unrelated failure recorded meanwhile still stands.
	s.mu.Lock()
	if s.statePersistErr != nil {
		if s.statusErr == s.statePersistErr {
			s.statusErr = nil
		}
		if s.lastErr == s.statePersistErr {
			s.lastErr = nil
		}
		s.statePersistErr = nil
	}
	s.mu.Unlock()
}

type byteRange struct {
	start int64
	end   int64
}

type completionStats struct {
	totalBytes            int64
	completedTotalBytes   int64
	wantedBytes           int64
	completedWantedBytes  int64
	wantedPieces          int
	completedWantedPieces int
}

func (s *Session) completionStatsLocked() completionStats {
	return s.stats
}

// recomputeStatsLocked fully recalculates completion stats from scratch and caches
// them. It rebuilds the cached wanted ranges too, and walks the pieces and the
// ranges together (both are in offset order), so it costs O(files + pieces) where
// a per-piece scan of every range cost O(files x pieces).
func (s *Session) recomputeStatsLocked() {
	if s.Storage == nil || s.Torrent == nil {
		s.stats = completionStats{}
		return
	}
	var stats completionStats
	stats.totalBytes = s.Storage.TotalSize()
	s.invalidateStatsRangesLocked()
	ranges := s.statsRangesLocked()

	for _, r := range ranges {
		stats.wantedBytes += r.end - r.start
	}

	pieceLenValue := s.Storage.PieceLengthValue()
	first := 0 // the first range that ends after the current piece starts
	for i, state := range s.PieceStates {
		pieceLen := s.Storage.PieceLength(int64(i))
		if state == PieceCompleted {
			stats.completedTotalBytes += pieceLen
		}

		pieceStart := int64(i) * pieceLenValue
		for first < len(ranges) && ranges[first].end <= pieceStart {
			first++
		}
		wantedOverlap := overlapFrom(ranges, first, pieceStart, pieceStart+pieceLen)
		if wantedOverlap > 0 {
			stats.wantedPieces++
			if state == PieceCompleted {
				stats.completedWantedBytes += wantedOverlap
				stats.completedWantedPieces++
			}
		}
	}
	s.stats = stats
}

// wantedStatsRangesLocked returns the wanted byte ranges used for completion stats,
// synthesizing a whole-storage range for legacy single-file torrents whose metadata
// carries no file list. The ranges are sorted by offset and do not overlap. Caller
// holds s.mu.
func (s *Session) wantedStatsRangesLocked() []byteRange {
	if s.Storage == nil || s.Torrent == nil {
		return nil
	}
	ranges := s.wantedFileRangesLocked()
	if len(ranges) == 0 && len(s.Torrent.Files) == 0 && s.Storage.TotalSize() > 0 {
		ranges = []byteRange{{start: 0, end: s.Storage.TotalSize()}}
	}
	return ranges
}

// statsRangesLocked returns the cached wanted ranges (see wantedStatsRangesLocked),
// rebuilding them if a change invalidated them. Caller holds s.mu for writing.
func (s *Session) statsRangesLocked() []byteRange {
	if !s.statsRangesValid {
		s.statsRanges = s.wantedStatsRangesLocked()
		s.statsRangesValid = true
	}
	return s.statsRanges
}

// invalidateStatsRangesLocked drops the cached wanted ranges. Call it on every
// change to the file priorities, the file list or the storage. Caller holds s.mu
// for writing.
func (s *Session) invalidateStatsRangesLocked() {
	s.statsRanges = nil
	s.statsRangesValid = false
}

// pieceWantedOverlapLocked returns the number of bytes the given piece overlaps with the
// wanted ranges, which must be sorted and non-overlapping (see wantedStatsRangesLocked):
// a binary search finds the first range that can overlap the piece, so the cost is
// O(log files) plus the ranges the piece actually overlaps. Caller holds s.mu.
func (s *Session) pieceWantedOverlapLocked(idx int, ranges []byteRange) int64 {
	pieceStart := int64(idx) * s.Storage.PieceLengthValue()
	pieceEnd := pieceStart + s.Storage.PieceLength(int64(idx))
	// Ranges do not overlap, so their ends are sorted too: find the first one
	// that ends after the piece starts.
	lo, hi := 0, len(ranges)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if ranges[mid].end <= pieceStart {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return overlapFrom(ranges, lo, pieceStart, pieceEnd)
}

// overlapFrom sums the overlap of [start, end) with ranges[first:], stopping at the
// first range that starts at or after end. ranges must be sorted and non-overlapping.
func overlapFrom(ranges []byteRange, first int, start, end int64) int64 {
	var overlap int64
	for i := first; i < len(ranges) && ranges[i].start < end; i++ {
		overlapStart := maxInt64(start, ranges[i].start)
		overlapEnd := minInt64(end, ranges[i].end)
		if overlapEnd > overlapStart {
			overlap += overlapEnd - overlapStart
		}
	}
	return overlap
}

// updateStatsOnPieceCompleteLocked incrementally updates the cached completion stats when
// a single piece transitions to PieceCompleted. It runs under the session write lock
// on every piece completion, so it uses the cached wanted ranges and allocates
// nothing. Caller holds s.mu.
func (s *Session) updateStatsOnPieceCompleteLocked(idx int) {
	if s.Storage == nil {
		return
	}
	pieceLen := s.Storage.PieceLength(int64(idx))
	s.stats.completedTotalBytes += pieceLen
	wantedOverlap := s.pieceWantedOverlapLocked(idx, s.statsRangesLocked())
	if wantedOverlap > 0 {
		s.stats.completedWantedBytes += wantedOverlap
		s.stats.completedWantedPieces++
	}
}

func (s *Session) wantedFileRangesLocked() []byteRange {
	if s.Torrent == nil {
		return nil
	}

	ranges := make([]byteRange, 0, len(s.Torrent.Files))
	var fileStart int64
	for i, f := range s.Torrent.Files {
		fileEnd := fileStart + f.Length
		priority := PriorityNormal
		if len(s.filePriorities) > 0 && i < len(s.filePriorities) {
			priority = s.filePriorities[i]
		}
		if priority != PrioritySkip && fileEnd > fileStart {
			ranges = append(ranges, byteRange{start: fileStart, end: fileEnd})
		}
		fileStart = fileEnd
	}
	return ranges
}

func minInt64(a, b int64) int64 {
	if a < b {
		return a
	}
	return b
}

func maxInt64(a, b int64) int64 {
	if a > b {
		return a
	}
	return b
}

func (s *Session) markPieceCompleted(index int64) {
	s.mu.Lock()
	if s.PieceStates[index] == PieceCompleted {
		s.mu.Unlock()
		return
	}
	s.setPieceStateLocked(int(index), PieceCompleted)
	s.lastErr = nil
	s.statusErr = nil
	s.signalPieceWaitersLocked(index)
	seqChanged := s.sequence != nil && s.sequencePieceCompletedLocked(index)
	onStateChange := s.OnStateChange
	// Skip the resume persist if the session is closing so a late piece write (the
	// async pool is not awaited by Close) cannot recreate a .state file a remove is
	// deleting — mirroring finishVerify.
	if !s.closing && !s.closed {
		s.stateDirty = true
	}

	var completedNow bool
	if !s.completedAnnounced && !s.metadataMode && s.Storage != nil {
		stats := s.completionStatsLocked()
		if stats.completedTotalBytes == stats.totalBytes && stats.totalBytes > 0 {
			s.completedAnnounced = true
			s.queueTrackerEventLocked("completed")
			completedNow = true
		}
	}
	s.mu.Unlock()

	// Notify active peers
	s.broadcastHave(uint32(index))

	// An episode finished and the plan moved on: persist the new priorities.
	if seqChanged && onStateChange != nil {
		onStateChange()
	}

	if completedNow {
		select {
		case s.resumeCh <- struct{}{}:
		default:
		}
	}
}

func (s *Session) resetProgressAfterStorageRepair(index int64) {
	hotPieces.purgeSession(s.hotCacheID)
	s.mu.Lock()
	for i := range s.PieceStates {
		s.PieceStates[i] = PieceEmpty
	}
	s.PieceStates[index] = PieceCompleted
	s.markPadPiecesCompleteLocked() // no file backs them, so no repair touched them
	s.recomputeNeededLocked()
	s.recomputeStatsLocked()
	s.recomputeSequenceLocked()
	s.lastErr = nil
	s.statusErr = nil
	s.signalPieceWaitersLocked(index)
	if !s.closing && !s.closed {
		s.stateDirty = true
	}

	var completedNow bool
	if !s.completedAnnounced && !s.metadataMode && s.Storage != nil {
		stats := s.completionStatsLocked()
		if stats.completedTotalBytes == stats.totalBytes && stats.totalBytes > 0 {
			s.completedAnnounced = true
			s.queueTrackerEventLocked("completed")
			completedNow = true
		}
	}
	s.mu.Unlock()

	s.flushState()

	s.broadcastHave(uint32(index))

	if completedNow {
		select {
		case s.resumeCh <- struct{}{}:
		default:
		}
	}
}
