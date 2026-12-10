package downloader

import (
	"context"
	"crypto/sha1"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"path/filepath"
	"reflect"
	"sync"
	"sync/atomic"
	"time"

	"sainttorrent/pkg/dht"
	"sainttorrent/pkg/logging"
	"sainttorrent/pkg/mse"
	"sainttorrent/pkg/peer"
	"sainttorrent/pkg/storage"
	"sainttorrent/pkg/torrent"
	"sainttorrent/pkg/utp"
)

// PieceState represents the download state of a piece.
type PieceState int

const (
	PieceEmpty       PieceState = iota
	PieceDownloading PieceState = iota
	PieceCompleted   PieceState = iota
	// PieceUnverified means resume data claims this piece is complete but it has not
	// yet been hash-checked. The picker treats it as "present" (does not re-download
	// it), but it is never advertised, served, or counted toward seeding until the
	// background verification pass promotes it to PieceCompleted.
	PieceUnverified PieceState = iota
)

// BlockSize is the standard block length for BitTorrent transfers (16 KB).
const BlockSize = 16384

// blockRequestTimeout is how long an outstanding block request may go unanswered
// before pump re-arms it (and, after maxBlockRequestRetries, drops the peer). A var
// (not const) so tests can shorten it; treat it as a constant in production.
var blockRequestTimeout = 20 * time.Second

const maxBlockRequestRetries = 2

// maxUploadQueue bounds the number of pending block requests a single peer may have
// queued for upload while the upload limiter accrues tokens. Serving is non-blocking
// (see uploadPump in runPeerMessageLoop), so a peer requesting faster than the upload
// limit allows would otherwise grow this queue without bound; past the cap we reject
// (fast-extension) or drop the request as backpressure. Sized generously so it never
// throttles a normally pipelining peer: 512 blocks * ~24 bytes ~= 12 KB per connection.
const maxUploadQueue = 512

// PeerState holds per-peer state visible to the TUI.
type PeerState struct {
	// Downloaded and Uploaded are cumulative byte counters bumped on the peer's
	// hot path WITHOUT holding s.mu. They must be accessed only via sync/atomic
	// (AddInt64/LoadInt64); never read or copy them with a plain struct copy.
	// Keep these counters first so they stay 64-bit aligned on 32-bit platforms
	// while remaining plain int64 fields for the snapshots GetActivePeers hands
	// to the TUI.
	Downloaded int64
	Uploaded   int64

	IP            string
	Port          uint16
	Choked        bool
	Interested    bool
	DownloadSpeed float64 // Bytes per second
	UploadSpeed   float64 // Bytes per second
	Active        bool
	AmChoking     bool
	LastAttempt   time.Time
	// Dialable means IP:Port came from tracker/DHT discovery or an outbound dial,
	// rather than only from an inbound connection's usually-ephemeral source port.
	Dialable bool
	// Dialing prevents tracker, DHT, maintenance, and resume paths from launching
	// duplicate concurrent attempts to the same endpoint.
	Dialing bool
	// WebSeed marks a synthetic HTTP source entry. It is kept out of peer-wire
	// choking and upload stats because no BitTorrent peer exists behind it.
	WebSeed bool
	// Source records who supplied this address, so a magnet whose metadata
	// turns out private can drop what DHT and PEX gave it (BEP 27).
	Source PeerSource
	// FailCount counts connection attempts that failed in a row; past
	// maxPeerFailCount the peer is rarely redialed.
	FailCount uint8
	// seenAt is when DHT, PEX or a tracker last listed the address. An entry
	// recorded while every outbound slot was busy has no LastAttempt yet, and
	// prunePeersLocked ages it by this instead of evicting it first.
	seenAt time.Time
	// holepunchRelays are connected peers that can introduce us to this one
	// (BEP 55), most recent first; see noteHolepunchRelaysLocked.
	holepunchRelays [maxHolepunchRelays]string
	// holepunchAt is when we last asked a relay to introduce us.
	holepunchAt time.Time

	WindowBlocks         int
	TargetWindowBlocks   int
	OutstandingBlocks    int
	OutstandingBytes     int64
	PipelineQueueSeconds float64
	PipelineRTT          time.Duration
	PipelineRate         float64
	TimeoutRate          float64
	AppLimited           bool
	BudgetLimited        bool
	PieceCapLimited      bool
	WriterLimited        bool
}

// FilePriority controls download ordering for files.
type FilePriority int

const (
	PrioritySkip   FilePriority = 0
	PriorityLow    FilePriority = 1
	PriorityNormal FilePriority = 2
	PriorityHigh   FilePriority = 3
)

// Session orchestrates the download/upload of a single torrent.
type Session struct {
	Torrent   *torrent.Torrent
	Storage   storage.Storage
	PeerID    [20]byte
	Port      uint16
	StartTime time.Time
	AddedAt   time.Time
	// EncryptionPolicy controls whether peer connections use MSE/PE. Sessions
	// created directly default to plaintext compatibility; the CLI-managed
	// TorrentManager sets its configured policy when adding sessions.
	EncryptionPolicy mse.Policy

	mu sync.RWMutex
	// Downloaded and Uploaded are cumulative session byte counters. They are
	// updated on the peer hot path via atomics (no s.mu), so other accesses use
	// the atomic methods too rather than taking the lock.
	Downloaded  atomic.Int64
	Uploaded    atomic.Int64
	PieceStates []PieceState
	// neededPieces is the incrementally-maintained set of pieces that are still
	// PieceEmpty and wanted (file priority != skip). neededBuckets indexes the same
	// set by priority and swarm availability so selection does not scan every needed
	// piece while holding s.mu. The set is still kept for cheap endgame checks and
	// tests; stale entries are re-verified before claiming. Guarded by s.mu like
	// PieceStates.
	neededPieces       map[int]struct{}
	neededBuckets      neededPieceBuckets
	pieceWantedCache   []bool
	piecePriorityCache []FilePriority
	// fileStartOffsets is the cumulative byte offset of each file within the
	// concatenated torrent (entry i is file i's start; the final entry is the total
	// size). Built once per file set (metadata arrival) so fileStartOffsetLocked and
	// the piece-cache sweep are O(1)/O(files) instead of recomputing a prefix sum on
	// every lookup. Guarded by s.mu.
	fileStartOffsets  []int64
	downloadingPieces map[int]struct{}
	// pickGen advances (under s.mu) whenever a piece may have become pickable: it
	// joined the needed set, the set was rebuilt, or the set emptied (endgame
	// begins). A peer loop whose last pick found nothing skips the picker until it
	// moves (see pump); it is read without s.mu.
	pickGen atomic.Uint64
	// pieceAvailability[i] counts how many currently-connected peers advertise piece
	// i (via bitfield/Have, decremented on disconnect). The picker prefers rarer
	// pieces (#7, rarest-first) so the swarm keeps more pieces fetchable. Same length
	// as PieceStates; guarded by s.mu.
	pieceAvailability []int
	Peers             map[string]*PeerState
	activePeers       map[string]*peer.Client // for sending Have messages
	// liveConns mirrors activePeers with what other connections' loops need
	// to know about each connection (BEP 55 relaying, PEX of inbound peers).
	liveConns      map[string]*liveConn
	admission      peerAdmission // connection admission and bans; see peer_admission.go
	pipelineBudget *pipelineByteBudget

	// Async hash/write pool (item #2). Completed-piece buffers are handed to a small
	// background worker pool that verifies the SHA-1, writes to storage, and persists
	// fast-resume state — keeping that disk/CPU work off the peer read loop so the
	// socket keeps draining and new requests keep flowing. Created lazily on the
	// first completed piece; workers stop on ctx cancellation and are intentionally
	// not tracked by s.wg (like background verification) so Close never blocks on a
	// disk write wedged on slow I/O.
	pieceWriteCh   chan pieceWriteJob
	pieceWriteOnce sync.Once

	// hotCacheID keys this session's entries in the process-wide hotPieces read
	// cache (see hot_piece_cache.go).
	hotCacheID uint64

	// pieceBufPool recycles full-piece assembly buffers so a completed piece no
	// longer costs a fresh allocation on the peer hot path; the write worker returns
	// each buffer once the piece is written. uploadBlockPool recycles the block-sized
	// buffers the seed path reads served blocks into before SendPiece streams them.
	// Both hold *[]byte so Put boxes only a pointer, and sync.Pool Get/Put are per-P
	// and lock-free — no contention added to the hot path.
	pieceBufPool    sync.Pool
	uploadBlockPool sync.Pool

	stateDirty bool
	closing    bool
	stats      completionStats
	// statsRanges caches wantedStatsRangesLocked (sorted, non-overlapping) so a
	// piece completion finds its wanted bytes with a binary search instead of
	// rebuilding every file's range under s.mu. statsRangesValid is cleared by
	// every change to the file priorities, the file list or the storage (see
	// invalidateStatsRangesLocked); statsRangesLocked rebuilds it on next use.
	statsRanges      []byteRange
	statsRangesValid bool
	flushMu          sync.Mutex
	// stateFlushCh wakes the persistence goroutine so a pause checkpoints promptly
	// without running the flush (and its file syncs) on the caller's goroutine.
	stateFlushCh chan struct{}

	// infoHashHex is the info-hash in hex, fixed at creation so a crash guard
	// can name the torrent without taking s.mu. crash is the manager's crash
	// recorder (nil without persistence); see crashGuard.
	infoHashHex string
	crash       atomic.Pointer[crashRecorder]

	lifecycleMu         sync.Mutex
	ctx                 context.Context
	cancel              context.CancelFunc
	wg                  sync.WaitGroup
	closeOnce           sync.Once
	listener            net.Listener
	utpSocket           *utp.Socket
	sharedInbound       bool
	outboundSlots       chan struct{}  // semaphore bounding concurrent outbound dials (lock-free)
	inboundSlots        chan struct{}  // semaphore bounding concurrent inbound connections (lock-free)
	globalOutboundSlots chan struct{}  // manager-wide outbound cap shared across sessions (nil if standalone)
	globalInboundSlots  chan struct{}  // manager-wide inbound cap shared across sessions (nil if standalone)
	extAddrs            *externalAddrs // manager-wide external addresses (nil if standalone)
	currentSpeed        float64
	currentUploadSpeed  float64
	liveTransfer        bool // counted in liveTransfers
	trackerSeeders      int
	trackerLeechers     int
	trackerCompleted    int
	lastErr             error
	statusErr           error // current blocking failure; drives Error status
	statePersistErr     error // last resume-persist failure, cleared once it recovers
	lastTrackerErr      error
	paused              bool
	pauseEpoch          uint64 // increments when active connections are closed for pause
	closed              bool
	started             bool
	resumeCh            chan struct{} // signal to wake tracker loop on resume
	// pauseStateCh is closed and replaced with a fresh channel on every
	// Pause/Resume transition. Waiters (e.g. webseed request goroutines) read
	// it under s.mu via pauseStateSignal and block on it instead of polling
	// s.mu on a timer for pause changes.
	pauseStateCh       chan struct{}
	trackerEvents      []string // Queue of pending tracker events
	completedAnnounced bool
	stoppedAnnounced   bool

	// quarantined marks a torrent restored paused because the last run crashed
	// in its code (see classifyPreviousRun). Its status is "Paused after
	// crash", LastError is quarantineErr (quarantineNote as an error), and it
	// is not verified: storage or verification may be what crashed. Resuming
	// clears it. Guarded by mu.
	quarantined    bool
	quarantineNote string
	quarantineErr  error
	// autoPaused marks a pause this start applied on its own, to every
	// torrent (--start-paused, or two unexplained crashes in a row), rather
	// than the user: session.json keeps the torrent's own pause state, so the
	// next start restores it as it was. Pause makes it the user's; Resume
	// clears it. Guarded by mu.
	autoPaused bool

	// Background verification of legacy hints and changed files. Durable pieces
	// whose metadata still matches are restored immediately.
	verifyOnStartup    bool
	verifyCheckedBytes int64
	verifyTotalBytes   int64
	verifyStartTime    time.Time
	verifying          bool
	verifyStarted      bool
	verifyQueued       bool // paused recheck waiting for the paused slot
	verifyFullScan     bool
	verifyDone         chan struct{}
	verifyGateRelease  func() // releases this session's global verification slot (once)
	pieceWaiters       map[int64]*pieceWaiter

	// Sequential mode biases piece selection toward one or more read cursors plus
	// readahead windows. SetSequentialMode owns the session-wide window; live
	// TorrentReaders register their own current windows so concurrent streams do
	// not overwrite each other's readahead.
	sequentialMode            bool
	sequentialStartPiece      int64
	sequentialReadaheadPieces int
	sequentialReaderWindows   map[int64]sequentialReadWindow
	nextSequentialReaderID    int64

	OnStateChange         func()
	MagnetURI             string
	pendingFilePriorities []FilePriority

	// File selection and priorities (mutate only via locked setters/helpers).
	// One entry per Torrent.Files entry; a pad file's is always PrioritySkip.
	filePriorities []FilePriority

	// Episode batches (sequence.go): the plan driving filePriorities, a plan
	// restored before metadata arrived, and the state derived from both.
	sequence        *SequencePlan
	pendingSequence *SequencePlan
	seq             sequenceState

	// padMask maps the torrent's BEP 47 pad ranges (nil without pad files). It
	// is set with the torrent's metadata, under mu, and never modified; a peer
	// loop copies the pointer into each piece it opens and reads it lock-free.
	padMask *padMask

	// Bandwidth limiting
	DownloadLimiter       *RateLimiter
	UploadLimiter         *RateLimiter
	GlobalDownloadLimiter *RateLimiter
	GlobalUploadLimiter   *RateLimiter

	// Choking strategy state
	chokeTimer      *time.Ticker
	optimisticTimer *time.Ticker

	// Metadata exchange state
	metadataSize        int
	metadataBuf         []byte
	metadataPieces      []bool
	metadataCompleted   bool
	metadataMode        bool
	metadataEpoch       uint64    // advances whenever the accumulator is discarded; peers re-request
	metadataProgressAt  time.Time // when the accumulator was last sized or took a block
	metadataCompletedCh chan struct{}
	// Blame for failed ut_metadata assemblies (see noteMetadataRoundFailedLocked).
	// metadataFrom is the admission host key that supplied each accepted block
	// (parallel to metadataPieces; "" for loopback, which is never blamed).
	// metadataSizedBy, metadataSizedAt and metadataRoundBlocks describe the
	// current round: who sized the accumulator, when, and how many blocks it has
	// taken since, which is how a round fed too slowly is told from a live one.
	// metadataResetAt is when the last failed round was discarded. After a failed
	// round several hosts fed, metadataSolo makes every later round come from a
	// single connection, metadataOwner (since metadataOwnedAt), so the next
	// failure has exactly one supplier. metadataSuspects holds the hosts that
	// sized or fed a failed round (see maxMetadataSuspects), and
	// metadataFailStreak and metadataNextRoundAt back off new rounds after
	// consecutive failures. All guarded by mu.
	metadataFrom         []string
	metadataSizedBy      string
	metadataSizedAt      time.Time
	metadataRoundBlocks  int
	metadataResetAt      time.Time
	metadataSolo         bool
	metadataOwner        *peer.Client
	metadataOwnedAt      time.Time
	metadataSuspects     map[string]time.Time
	metadataFailStreak   int
	metadataNextRoundAt  time.Time
	DHT                  *dht.DHT
	downloadDir          string
	fallbackDownloadDirs []string
	storageFactory       storage.Factory

	// metadataInitDone is set while onMetadataDownloaded builds storage without
	// s.mu and is closed once the result is published; Close waits on it.
	metadataInitDone chan struct{}
	// verifiedMetadata keeps hash-verified info bytes whose storage could not
	// be built, and metadataRetryTimer retries the build from them after
	// metadataRetryDelay, so the swarm is never asked for them again.
	verifiedMetadata   []byte
	metadataRetryTimer *time.Timer
	metadataRetryDelay time.Duration
	// claimPaths reserves the payload paths with the manager before storage is
	// built on them (nil for a standalone session); releaseClaims gives the
	// reservation back and is called by the manager, never by Close.
	claimPaths    func(infoHash [20]byte, baseDir string, files []storage.FileInfo) (release func(), err error)
	releaseClaims func()
	// migratePaths moves payload files an older version wrote under their
	// pre-sanitizer names to the current ones once the paths are claimed (nil
	// for a standalone session; see TorrentManager.migrateLegacyPaths).
	migratePaths func(infoHash [20]byte, baseDir string, files []torrent.File) (moved int)
}

// errSessionClosing reports work refused or abandoned because the session is
// shutting down.
var errSessionClosing = errors.New("session is closing")

// Backoff for rebuilding storage from verified metadata after a failed build:
// the files belong to another torrent, or the volume is missing or full.
const (
	metadataStorageRetryMin = 30 * time.Second
	metadataStorageRetryMax = 10 * time.Minute
)

// isNilStorage reports whether st is nil, including a nil pointer boxed in the
// interface, which a factory must never hand back as a usable Storage.
func isNilStorage(st storage.Storage) bool {
	if st == nil {
		return true
	}
	v := reflect.ValueOf(st)
	return v.Kind() == reflect.Pointer && v.IsNil()
}

// NewSession creates a new download session for a torrent.
func NewSession(tor *torrent.Torrent, st storage.Storage, peerID [20]byte, port uint16, downloadDir string) (*Session, error) {
	return newSession(tor, st, peerID, port, downloadDir, false)
}

func newSession(tor *torrent.Torrent, st storage.Storage, peerID [20]byte, port uint16, downloadDir string, verifyOnStartup bool) (*Session, error) {
	numPieces := len(tor.PieceHashes)
	states := make([]PieceState, numPieces)

	ctx, cancel := context.WithCancel(context.Background())

	// Every file starts at Normal priority; pad files are always skipped.
	priorities := newFilePriorities(tor.Files)

	metadataMode := tor.PieceLength == 0
	var mask *padMask
	if !metadataMode {
		mask = newPadMask(tor.Files, tor.PieceLength, numPieces)
	}

	resolvedDir := downloadDir
	if st != nil && resolvedDir == "" {
		resolvedDir = st.BaseDir()
	}

	sess := &Session{
		infoHashHex:         hex.EncodeToString(tor.InfoHash[:]),
		verifyOnStartup:     verifyOnStartup,
		Torrent:             tor,
		Storage:             st,
		PeerID:              peerID,
		Port:                port,
		StartTime:           time.Now(),
		AddedAt:             time.Now(),
		EncryptionPolicy:    mse.PolicyDisable,
		PieceStates:         states,
		pieceAvailability:   make([]int, numPieces),
		Peers:               make(map[string]*PeerState),
		activePeers:         make(map[string]*peer.Client),
		downloadingPieces:   make(map[int]struct{}),
		pipelineBudget:      newPipelineByteBudget(dynamicPipelineSessionBudgetBytes),
		ctx:                 ctx,
		cancel:              cancel,
		resumeCh:            make(chan struct{}, 1),
		stateFlushCh:        make(chan struct{}, 1),
		pauseStateCh:        make(chan struct{}),
		filePriorities:      priorities,
		padMask:             mask,
		hotCacheID:          nextHotPieceSessionID.Add(1),
		DownloadLimiter:     NewRateLimiter(0), // unlimited by default
		UploadLimiter:       NewRateLimiter(0), // unlimited by default
		metadataMode:        metadataMode,
		metadataCompletedCh: make(chan struct{}),
		downloadDir:         resolvedDir,
		trackerEvents:       []string{"started"},
		outboundSlots:       make(chan struct{}, maxOutboundPeers),
		inboundSlots:        make(chan struct{}, maxInboundPeers),
	}

	if !metadataMode {
		// Cheaply load fast-resume hints (no hashing). Actual hash verification runs in
		// the background once Start() is called, keeping startup off the hashing path.
		sess.loadResumeState()
	}

	return sess, nil
}

func (s *Session) allowsDecentralizedPeerDiscoveryLocked() bool {
	return s.Torrent == nil || !s.Torrent.Private
}

// maxPieceBufLen bounds one piece-assembly buffer. torrent.Parse already refuses
// longer pieces; this keeps a Session built from any other Torrent or Storage
// from panicking in make() (a length past int on 32-bit builds) or aborting the
// process with an out-of-memory no recover can catch.
const maxPieceBufLen = torrent.MaxPieceLength

// getPieceBuf borrows a piece-assembly buffer sliced to exactly length. Buffers
// are allocated at the standard piece length so every piece but the last reuses
// them directly; putPieceBuf (from the write worker) returns them afterward.
func (s *Session) getPieceBuf(length int64) *[]byte {
	if length < 0 || length > maxPieceBufLen {
		// Not allocatable as one buffer. An empty one fails the caller's
		// assembly check, which returns the piece to the picker instead of
		// crashing the peer goroutine and with it the whole process.
		empty := []byte{}
		return &empty
	}
	if v := s.pieceBufPool.Get(); v != nil {
		bp := v.(*[]byte)
		if int64(cap(*bp)) >= length {
			*bp = (*bp)[:length]
			return bp
		}
	}
	// Empty pool: allocate at the standard piece length (never smaller than any
	// individual piece) so the buffer is reusable for subsequent full pieces.
	n := length
	if s.Storage != nil {
		if std := s.Storage.PieceLengthValue(); std > n && std <= maxPieceBufLen {
			n = std
		}
	}
	b := make([]byte, n)
	b = b[:length]
	return &b
}

// putPieceBuf returns a piece-assembly buffer to the pool, restored to full
// capacity so the next borrow can slice it to any piece length.
func (s *Session) putPieceBuf(bp *[]byte) {
	if bp == nil || cap(*bp) == 0 {
		return
	}
	*bp = (*bp)[:cap(*bp)]
	s.pieceBufPool.Put(bp)
}

// getUploadBlockBuf borrows a block-sized buffer (capacity BlockSize) for reading
// a served block off storage; the caller slices it to the request length.
func (s *Session) getUploadBlockBuf() *[]byte {
	if v := s.uploadBlockPool.Get(); v != nil {
		return v.(*[]byte)
	}
	b := make([]byte, BlockSize)
	return &b
}

// putUploadBlockBuf returns a served-block buffer to the pool at full capacity.
func (s *Session) putUploadBlockBuf(bp *[]byte) {
	if bp == nil {
		return
	}
	*bp = (*bp)[:cap(*bp)]
	s.uploadBlockPool.Put(bp)
}

func (s *Session) allowsDHTAnnounceLocked() bool {
	// A magnet session does not know the BEP 27 private flag until metadata
	// arrives, so it may use get_peers for bootstrap but must not publish itself.
	return s.Torrent != nil && !s.Torrent.Private && !s.metadataMode
}

// TotalPieces returns the number of pieces in the torrent.
func (s *Session) TotalPieces() int {
	return len(s.Torrent.PieceHashes)
}

// PercentComplete returns the percentage of the torrent that has been downloaded.
func (s *Session) PercentComplete() float64 {
	s.mu.RLock()
	defer s.mu.RUnlock()

	if s.Storage == nil {
		return 0.0
	}

	stats := s.completionStatsLocked()
	if stats.wantedBytes == 0 {
		return 100.0
	}
	return (float64(stats.completedWantedBytes) / float64(stats.wantedBytes)) * 100.0
}

// TotalSize returns the total size of the torrent.
func (s *Session) TotalSize() int64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.Storage == nil {
		return 0
	}
	return s.Storage.TotalSize()
}

// Files returns a list of files in the torrent.
func (s *Session) Files() []torrent.File {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.Torrent == nil {
		return nil
	}
	return s.Torrent.Files
}

func (s *Session) logIdentityLocked() (string, string) {
	if s == nil || s.Torrent == nil {
		return "", ""
	}
	return fmt.Sprintf("%x", s.Torrent.InfoHash), s.Torrent.Name
}

// DownloadSpeed returns the average download speed since session start.
func (s *Session) DownloadSpeed() float64 {
	s.mu.RLock()
	defer s.mu.RUnlock()

	elapsed := time.Since(s.StartTime).Seconds()
	if elapsed <= 0 {
		return 0.0
	}
	return float64(s.Downloaded.Load()) / elapsed
}

// Start begins the download session.
// P1 FIX: Listener binds synchronously before launching goroutines,
// ensuring Port is correct before the first tracker announce.
func (s *Session) Start() {
	s.lifecycleMu.Lock()
	s.mu.Lock()
	if s.closed || s.ctx.Err() != nil {
		s.mu.Unlock()
		s.lifecycleMu.Unlock()
		return
	}
	if s.started {
		wasPaused := s.paused
		wasQuarantined := false
		if wasPaused {
			s.paused = false
			s.autoPaused = false
			// Resuming is the user's go-ahead for a quarantined torrent too.
			wasQuarantined = s.clearQuarantineLocked()
			// Wake pause-state waiters (webseeds, the DHT loop) as Resume does.
			s.renewPauseStateChLocked()
			s.queueTrackerEventLocked("started")
			for _, pState := range s.Peers {
				if !pState.Active {
					pState.LastAttempt = time.Time{}
				}
			}
		}
		s.mu.Unlock()
		s.lifecycleMu.Unlock()
		if wasPaused {
			if logging.Enabled() {
				s.mu.RLock()
				infoHash, name := s.logIdentityLocked()
				s.mu.RUnlock()
				logging.Info("session_resumed",
					logging.String("info_hash", infoHash),
					logging.String("name", name),
				)
			}
			select {
			case s.resumeCh <- struct{}{}:
			default:
			}
			if wasQuarantined {
				s.maybeStartVerification()
			}
		}
		return
	}
	s.started = true
	s.mu.Unlock()
	started := false
	defer func() {
		if !started {
			s.mu.Lock()
			s.started = false
			s.mu.Unlock()
			s.lifecycleMu.Unlock()
		}
	}()

	s.mu.RLock()
	sharedInbound := s.sharedInbound
	s.mu.RUnlock()

	var listener net.Listener
	if !sharedInbound {
		// Standalone sessions own their listener. Managed sessions use the
		// manager's shared listener and already have their advertised port set.
		var err error
		listener, err = net.Listen("tcp", fmt.Sprintf(":%d", s.Port))
		if err != nil {
			s.mu.Lock()
			s.lastErr = fmt.Errorf("inbound listener failed: %w", err)
			s.mu.Unlock()
			// Continue without listener — outbound connections still work.
		} else {
			s.mu.Lock()
			s.lastErr = nil
			s.listener = listener
			_, portStr, parseErr := net.SplitHostPort(listener.Addr().String())
			if parseErr == nil {
				var p int
				_, _ = fmt.Sscanf(portStr, "%d", &p)
				if p > 0 && p <= 65535 {
					s.Port = uint16(p)
				}
			}
			s.mu.Unlock()
		}
	}

	goroutineCount := 5 // tracker + speed monitor + choke loop + peer maintenance + state persist loop
	if listener != nil {
		goroutineCount = 6 // + inbound listener
	}
	s.mu.RLock()
	hasDHT := s.DHT != nil
	s.mu.RUnlock()
	webseeds := s.webseedSpecsForStart()
	goroutineCount += len(webseeds)
	if hasDHT {
		goroutineCount++
	}
	s.wg.Add(goroutineCount)
	s.lifecycleMu.Unlock()
	started = true
	go s.trackerLoop()
	go s.speedMonitorLoop()
	go s.chokeLoop()
	go s.peerMaintenanceLoop()
	go s.statePersistLoop()
	if listener != nil {
		go s.inboundListenerLoop()
	}
	if hasDHT {
		go s.dhtLoop()
	}
	for _, seed := range webseeds {
		seed := seed
		go func() {
			defer s.crashGuard("webseed")()
			s.webseedLoop(seed)
		}()
	}
	if logging.Enabled() {
		s.mu.RLock()
		port := s.Port
		metadataMode := s.metadataMode
		infoHash, name := s.logIdentityLocked()
		s.mu.RUnlock()
		logging.Info("session_started",
			logging.String("info_hash", infoHash),
			logging.String("name", name),
			logging.Uint16("port", port),
			logging.Bool("metadata_mode", metadataMode),
			logging.Bool("dht_attached", hasDHT),
			logging.Int("webseeds", len(webseeds)),
		)
	}

	// Kick off background fast-resume verification (no-op if nothing to verify,
	// or while the session is quarantined).
	s.maybeStartVerification()
}

// Close shuts down the session, releases its storage ownership, and waits for its
// lifecycle goroutines (tracker, peer, choke, listener, and DHT loops) to exit.
// Background piece verification is intentionally NOT awaited — a VerifyPiece read
// can be wedged on slow I/O — but its global verification slot is reclaimed here
// so capacity is never permanently lost, and it stops mutating the session once
// s.closed is set.
func (s *Session) Close() {
	closeInfoHash := ""
	closeName := ""
	if logging.Enabled() {
		s.mu.RLock()
		closeInfoHash, closeName = s.logIdentityLocked()
		s.mu.RUnlock()
		logging.Info("session_closing",
			logging.String("info_hash", closeInfoHash),
			logging.String("name", closeName),
		)
	}
	s.lifecycleMu.Lock()
	var gateRelease func()
	var verifyDone chan struct{}
	var storageToClose storage.Storage
	s.closeOnce.Do(func() {
		s.mu.Lock()
		s.closing = true
		// Storage being built for metadata was admitted before closing was set;
		// nothing new is admitted after it, and no retry is armed after it.
		metadataInit := s.metadataInitDone
		if s.metadataRetryTimer != nil {
			s.metadataRetryTimer.Stop()
			s.metadataRetryTimer = nil
		}
		// Shutdown is the last chance to record what has been downloaded. The
		// periodic hint flush clears stateDirty, so re-arm it when there is
		// anything to checkpoint.
		if s.stats.completedTotalBytes > 0 {
			s.stateDirty = true
		}
		wasStarted := s.started
		// Stop serving before the shutdown checkpoint runs. A peer read re-maps a
		// file the checkpoint released, and releasing that mapping again when the
		// storage closes moves the timestamps the checkpoint just recorded — which
		// would rehash on the next launch a torrent this one had already proved.
		if s.listener != nil {
			s.listener.Close()
			s.listener = nil
		}
		for _, client := range s.activePeers {
			_ = client.Conn.Close()
		}
		if s.DHT != nil && s.Torrent != nil {
			s.DHT.CancelLookup(s.Torrent.InfoHash)
		}
		s.mu.Unlock()
		if wasStarted {
			s.announceStopped()
		}
		if s.cancel != nil {
			s.cancel()
		}
		// Let that storage be published so it is closed below and RemoveSession
		// sees the files it created. The build never takes s.mu or lifecycleMu
		// before signalling, so this wait cannot deadlock.
		if metadataInit != nil {
			<-metadataInit
		}
		// The peer loops are cancelled and their connections gone, so nothing can
		// touch the files behind the checkpoint.
		s.flushState()

		s.mu.Lock()
		s.closed = true
		s.renewPauseStateChLocked()
		s.verifying = false
		s.verifyFullScan = false
		verifyDone = s.verifyDone
		s.verifyDone = nil
		gateRelease = s.verifyGateRelease
		s.verifyGateRelease = nil
		storageToClose = s.Storage
		s.broadcastPieceWaitersLocked()
		if s.chokeTimer != nil {
			s.chokeTimer.Stop()
		}
		if s.optimisticTimer != nil {
			s.optimisticTimer.Stop()
		}
		s.mu.Unlock()
	})
	s.lifecycleMu.Unlock()

	if storageToClose != nil {
		_ = storageToClose.Close()
	}
	hotPieces.purgeSession(s.hotCacheID)

	// Reclaim a verification slot held by a wedged VerifyPiece (outside any lock).
	if gateRelease != nil {
		gateRelease()
	}
	if verifyDone != nil {
		close(verifyDone)
	}

	s.wg.Wait()
	if logging.Enabled() {
		logging.Info("session_closed",
			logging.String("info_hash", closeInfoHash),
			logging.String("name", closeName),
		)
	}
}

func (s *Session) speedMonitorLoop() {
	defer s.wg.Done()
	defer s.crashGuard("speed_monitor")()
	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()

	var lastGlobalDownloaded int64
	var lastGlobalUploaded int64
	lastPeerDownloaded := make(map[string]int64)
	lastPeerUploaded := make(map[string]int64)

	for {
		select {
		case <-ticker.C:
			s.mu.Lock()
			if s.paused {
				s.currentSpeed = 0
				s.currentUploadSpeed = 0
				s.setLiveTransferLocked(false)
				lastGlobalDownloaded = s.Downloaded.Load()
				lastGlobalUploaded = s.Uploaded.Load()
				for _, pState := range s.Peers {
					pState.DownloadSpeed = 0
					pState.UploadSpeed = 0
				}
				s.mu.Unlock()
				continue
			}

			curDownloaded := s.Downloaded.Load()
			globalDiff := curDownloaded - lastGlobalDownloaded
			s.currentSpeed = float64(globalDiff)
			s.setLiveTransferLocked(globalDiff >= liveTransferThreshold)
			lastGlobalDownloaded = curDownloaded
			curUploaded := s.Uploaded.Load()
			globalUploadDiff := curUploaded - lastGlobalUploaded
			s.currentUploadSpeed = float64(globalUploadDiff)
			lastGlobalUploaded = curUploaded

			for addr, pState := range s.Peers {
				if pState.Active {
					peerDownloaded := atomic.LoadInt64(&pState.Downloaded)
					lastVal := lastPeerDownloaded[addr]
					peerDiff := peerDownloaded - lastVal
					pState.DownloadSpeed = float64(peerDiff)
					lastPeerDownloaded[addr] = peerDownloaded

					peerUploaded := atomic.LoadInt64(&pState.Uploaded)
					lastUploaded := lastPeerUploaded[addr]
					uploadDiff := peerUploaded - lastUploaded
					pState.UploadSpeed = float64(uploadDiff)
					lastPeerUploaded[addr] = peerUploaded
				} else {
					delete(lastPeerDownloaded, addr)
					delete(lastPeerUploaded, addr)
				}
			}
			// A peer can vanish from s.Peers entirely between ticks (pruned for the
			// cap, or dropped outright on inbound disconnect) without ever being
			// observed here as present-but-inactive, which is the only case the loop
			// above cleans up. Diff against the current map so those entries can't
			// orphan in these two maps forever.
			for addr := range lastPeerDownloaded {
				if _, ok := s.Peers[addr]; !ok {
					delete(lastPeerDownloaded, addr)
				}
			}
			for addr := range lastPeerUploaded {
				if _, ok := s.Peers[addr]; !ok {
					delete(lastPeerUploaded, addr)
				}
			}
			s.mu.Unlock()

		case <-s.ctx.Done():
			s.mu.Lock()
			s.currentSpeed = 0
			s.currentUploadSpeed = 0
			s.setLiveTransferLocked(false)
			for _, pState := range s.Peers {
				pState.DownloadSpeed = 0
				pState.UploadSpeed = 0
			}
			s.mu.Unlock()
			return
		}
	}
}

// setLiveTransferLocked records whether this session counts as a live transfer in
// the process-wide gauge that paused rechecks yield to. The caller holds s.mu.
func (s *Session) setLiveTransferLocked(live bool) {
	if live == s.liveTransfer {
		return
	}
	s.liveTransfer = live
	if live {
		liveTransfers.Add(1)
	} else {
		liveTransfers.Add(-1)
	}
}

// GetPieceStates returns a copy of the current piece states.
func (s *Session) GetPieceStates() []PieceState {
	s.mu.RLock()
	defer s.mu.RUnlock()

	statesCopy := make([]PieceState, len(s.PieceStates))
	copy(statesCopy, s.PieceStates)
	return statesCopy
}

// DownloadedBytes returns the number of downloaded bytes.
func (s *Session) DownloadedBytes() int64 {
	return s.Downloaded.Load()
}

// UploadedBytes returns the number of uploaded bytes.
func (s *Session) UploadedBytes() int64 {
	return s.Uploaded.Load()
}

// IsPaused returns whether the session is currently paused.
func (s *Session) IsPaused() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.paused
}

// LastError returns the last encountered error.
func (s *Session) LastError() error {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.quarantined {
		return s.quarantineErr
	}
	if s.statusErr != nil {
		return s.statusErr
	}
	if s.lastErr == nil {
		return s.lastTrackerErr
	}
	return s.lastErr
}

// CurrentSpeed returns the rolling 1-second download speed in bytes/sec.
func (s *Session) CurrentSpeed() float64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.currentSpeed
}

// CurrentUploadSpeed returns the rolling 1-second upload speed in bytes/sec.
func (s *Session) CurrentUploadSpeed() float64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.currentUploadSpeed
}

func (s *Session) hasInboundListenerLocked() bool {
	return (s.listener != nil || s.sharedInbound) && s.Port != 0
}

func (s *Session) setAdvertisedPort(port uint16) {
	if port == 0 {
		return
	}
	s.mu.Lock()
	if s.Port == port {
		s.mu.Unlock()
		return
	}
	s.Port = port
	started := s.started && !s.closed
	if started {
		s.queueTrackerEventLocked("started")
	}
	s.mu.Unlock()

	if started {
		select {
		case s.resumeCh <- struct{}{}:
		default:
		}
	}
}

func (s *Session) isCompletedLocked() bool {
	if s.Storage == nil || s.metadataMode || s.Torrent == nil || len(s.PieceStates) == 0 {
		return false
	}
	stats := s.completionStatsLocked()
	return stats.wantedBytes == 0 || (stats.wantedPieces > 0 && stats.completedWantedPieces == stats.wantedPieces)
}

// IsCompleted returns whether the download is completed.
func (s *Session) IsCompleted() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.isCompletedLocked()
}

func (s *Session) statusLocked() string {
	if s.quarantined {
		// Paused, and never checking: verification waits for a resume.
		return statusPausedAfterCrash
	}
	if s.verifying && !s.verifyFullScan && s.statusErr == nil {
		if s.verifyQueued {
			return "Queued"
		}
		return "Checking"
	}
	isCompleted := s.isCompletedLocked()
	if s.paused {
		if isCompleted {
			return "Stopped"
		}
		return "Paused"
	}
	if s.statusErr != nil {
		return "Error"
	}
	if s.metadataMode {
		return "Metadata"
	}

	if isCompleted {
		return "Seeding"
	}
	return "Downloading"
}

// statusPausedAfterCrash is the status of a quarantined session.
const statusPausedAfterCrash = "Paused after crash"

// Status returns the current status text (Downloading, Seeding, Paused,
// Paused after crash, Stopped, or Error).
func (s *Session) Status() string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.statusLocked()
}

// SessionSortSnapshot holds a snapshot of sorting keys.
type SessionSortSnapshot struct {
	StatusScore int
	AddedAt     time.Time
	Name        string
	InfoHashHex string
}

// GetSortSnapshot gathers sorting keys under a single read lock.
func (s *Session) GetSortSnapshot() SessionSortSnapshot {
	s.mu.RLock()
	defer s.mu.RUnlock()

	status := s.statusLocked()
	var statusScore int
	switch {
	// A paused torrent sorts with the paused ones even while its status reports the
	// recheck it is displaying progress for.
	case s.paused:
		statusScore = 2
	case status == "Downloading" || status == "Metadata" || status == "Checking" || status == "Queued":
		statusScore = 0
	case status == "Seeding":
		statusScore = 1
	case status == "Error":
		statusScore = 3
	default:
		statusScore = 4
	}

	name := ""
	infoHashHex := ""
	if s.Torrent != nil {
		name = s.Torrent.Name
		infoHashHex = fmt.Sprintf("%x", s.Torrent.InfoHash)
	}

	return SessionSortSnapshot{
		StatusScore: statusScore,
		AddedAt:     s.AddedAt,
		Name:        name,
		InfoHashHex: infoHashHex,
	}
}

// VerificationSnapshot reports disk checking separately from network transfer.
type VerificationSnapshot struct {
	Active         bool
	Queued         bool // waiting for the paused-recheck slot; nothing has been hashed yet
	CheckedBytes   int64
	TotalBytes     int64
	BytesPerSecond float64
}

// SessionSnapshot is a point-in-time copy of the display-facing fields the TUI
// needs for one session, gathered under a single read lock. The TUI takes one
// snapshot per data tick and renders every animation frame from it, so the
// ~10 Hz frame loop never re-locks the session on its download hot path (piece
// completion takes s.mu for writes). All fields are read O(1): completion stats
// come from the incrementally-maintained cache, never a fresh piece scan.
type SessionSnapshot struct {
	Verification  VerificationSnapshot
	Name          string
	InfoHash      [20]byte
	TotalSize     int64
	Percent       float64
	Status        string
	Paused        bool
	Completed     bool
	MetadataMode  bool
	DownloadSpeed float64 // rolling 1s download rate, bytes/sec
	UploadSpeed   float64 // rolling 1s upload rate, bytes/sec
	UploadedBytes int64
	LastError     error
	Sequence      SequenceSummary // the episode plan, Active false without one
}

// Snapshot gathers this session's display state under a single read lock,
// consolidating what were previously six-plus separate locked getter calls per
// row per frame (IsCompleted, Status, PercentComplete, CurrentSpeed, …). It is
// O(1), so it is cheap to call for every session on each UI tick.
func (s *Session) Snapshot() SessionSnapshot {
	s.mu.RLock()
	defer s.mu.RUnlock()

	snap := SessionSnapshot{
		Paused:        s.paused,
		MetadataMode:  s.metadataMode,
		DownloadSpeed: s.currentSpeed,
		UploadSpeed:   s.currentUploadSpeed,
		UploadedBytes: s.Uploaded.Load(),
		Status:        s.statusLocked(),
		Completed:     s.isCompletedLocked(),
		Sequence:      s.sequenceSummaryLocked(),
	}
	// Only a recheck of data the session already claims is reported as checking, the
	// same condition statusLocked uses. The opportunistic full scan of a freshly
	// added torrent runs alongside a normal download, so surfacing it would replace
	// real transfer progress with disk-scan progress for the length of the scan.
	checking := s.verifying && !s.verifyFullScan && !s.quarantined
	snap.Verification = VerificationSnapshot{Active: checking, Queued: checking && s.verifyQueued, CheckedBytes: s.verifyCheckedBytes, TotalBytes: s.verifyTotalBytes}
	if checking && !s.verifyStartTime.IsZero() {
		elapsed := time.Since(s.verifyStartTime).Seconds()
		if elapsed > 0 {
			snap.Verification.BytesPerSecond = float64(s.verifyCheckedBytes) / elapsed
		}
	}
	if s.Torrent != nil {
		snap.Name = s.Torrent.Name
		snap.InfoHash = s.Torrent.InfoHash
	}
	if s.Storage != nil {
		snap.TotalSize = s.Storage.TotalSize()
		stats := s.completionStatsLocked()
		if stats.wantedBytes == 0 {
			snap.Percent = 100.0
		} else {
			snap.Percent = (float64(stats.completedWantedBytes) / float64(stats.wantedBytes)) * 100.0
		}
	}
	// Mirror LastError()'s precedence exactly.
	if s.quarantined {
		snap.LastError = s.quarantineErr
	} else if s.statusErr != nil {
		snap.LastError = s.statusErr
	} else if s.lastErr == nil {
		snap.LastError = s.lastTrackerErr
	} else {
		snap.LastError = s.lastErr
	}
	return snap
}

// Name returns the torrent name, protected by a read lock.
func (s *Session) Name() string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.Torrent != nil {
		return s.Torrent.Name
	}
	return ""
}

// DownloadDir returns the download directory of the session, protected by a read lock.
func (s *Session) DownloadDir() string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.downloadDir
}

// SetFallbackDownloadDirs configures ordered alternatives for a metadata-only
// session. They are tried if deferred storage initialization fails after the
// magnet metadata arrives.
func (s *Session) SetFallbackDownloadDirs(dirs []string) {
	s.mu.Lock()
	s.fallbackDownloadDirs = append([]string(nil), dirs...)
	onStateChange := s.OnStateChange
	s.mu.Unlock()
	if onStateChange != nil {
		onStateChange()
	}
}

// MergeFallbackDownloadDirs adds ordered alternatives without discarding any
// already persisted for the session. The active directory is never retained as
// its own fallback.
func (s *Session) MergeFallbackDownloadDirs(dirs []string) {
	s.mu.Lock()
	activeDir := normalizedDirectory(s.downloadDir)
	merged := make([]string, 0, len(s.fallbackDownloadDirs)+len(dirs))
	seen := map[string]struct{}{activeDir: {}}
	for _, dir := range append(append([]string(nil), s.fallbackDownloadDirs...), dirs...) {
		normalized := normalizedDirectory(dir)
		if normalized == "" {
			continue
		}
		if _, ok := seen[normalized]; ok {
			continue
		}
		seen[normalized] = struct{}{}
		merged = append(merged, normalized)
	}
	changed := len(merged) != len(s.fallbackDownloadDirs)
	if !changed {
		for i := range merged {
			if merged[i] != s.fallbackDownloadDirs[i] {
				changed = true
				break
			}
		}
	}
	if changed {
		s.fallbackDownloadDirs = merged
	}
	onStateChange := s.OnStateChange
	s.mu.Unlock()
	if changed && onStateChange != nil {
		onStateChange()
	}
}

// FallbackDownloadDirs returns a copy of the session's ordered alternatives.
func (s *Session) FallbackDownloadDirs() []string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return append([]string(nil), s.fallbackDownloadDirs...)
}

func normalizedDirectory(dir string) string {
	if dir == "" {
		return ""
	}
	if absDir, err := filepath.Abs(dir); err == nil {
		dir = absDir
	}
	return filepath.Clean(dir)
}

// ContentPath returns the absolute on-disk path to this torrent's root item:
// the file itself for single-file torrents, or the top-level folder for
// multi-file torrents. ok is false when the path is not yet known, e.g. a
// magnet still fetching metadata with no file list.
//
// For both layouts the torrent name is the first component of every file path
// (see torrent.Parse), so joining it onto the download directory yields the
// item a user expects to be revealed in their file manager.
func (s *Session) ContentPath() (path string, ok bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.Torrent == nil {
		return "", false
	}
	// The first payload file: a pad file is never created on disk.
	var root []string
	for _, f := range s.Torrent.Files {
		if !f.Pad {
			root = f.Path
			break
		}
	}
	if len(root) == 0 || root[0] == "" {
		return "", false
	}
	return filepath.Join(s.downloadDir, root[0]), true
}

// renewPauseStateChLocked closes the current pause-state channel (waking any
// webseed goroutines blocked in pauseStateSignal) and installs a fresh one for
// subsequent waiters. Must be called with s.mu held for writing. Tests that
// construct a Session literal directly (bypassing NewSession) may leave
// pauseStateCh nil, so this tolerates a nil channel instead of closing it.
func (s *Session) renewPauseStateChLocked() {
	if s.pauseStateCh != nil {
		close(s.pauseStateCh)
	}
	s.pauseStateCh = make(chan struct{})
}

// IsMetadataMode returns whether the session is currently in metadata download mode.
func (s *Session) IsMetadataMode() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.metadataMode
}

// Pause pauses the session, closes active connections, and queues a stopped tracker event.
func (s *Session) Pause() {
	s.mu.Lock()
	if s.paused {
		// A pause this start applied on its own becomes the user's, and is
		// persisted from now on.
		madeUsers := s.autoPaused
		s.autoPaused = false
		s.mu.Unlock()
		if madeUsers && s.OnStateChange != nil {
			s.OnStateChange()
		}
		return
	}
	s.paused = true
	s.pauseEpoch++
	// A paused session receives no payload, so drop it from the gauge here rather
	// than leaving a stale sample for the next speed-monitor tick to clear: a paused
	// recheck must not keep yielding to a transfer that has already stopped.
	s.setLiveTransferLocked(false)
	s.renewPauseStateChLocked()
	s.queueTrackerEventLocked("stopped")
	for _, client := range s.activePeers {
		if client.Conn != nil {
			_ = client.Conn.Close()
		}
	}
	// Pausing makes the session quiescent, which is when a durable checkpoint is
	// worth taking. Hand it to the persistence goroutine: running the per-file
	// flush here would freeze the caller (the TUI update loop) for the length of a
	// full writeback.
	if s.DHT != nil && s.Torrent != nil {
		s.DHT.CancelLookup(s.Torrent.InfoHash)
	}
	s.stateDirty = true
	s.mu.Unlock()
	s.requestStateFlush()

	if logging.Enabled() {
		s.mu.RLock()
		infoHash, name := s.logIdentityLocked()
		s.mu.RUnlock()
		logging.Info("session_paused",
			logging.String("info_hash", infoHash),
			logging.String("name", name),
		)
	}

	// Signal tracker loop to announce immediately
	select {
	case s.resumeCh <- struct{}{}:
	default:
		// Already signaled
	}

	if s.OnStateChange != nil {
		s.OnStateChange()
	}
}

// Resume resumes the session and queues a started tracker event.
// P1 FIX: No longer spawns untracked goroutines — signals tracker loop via resumeCh.
func (s *Session) Resume() {
	s.mu.Lock()
	if !s.paused {
		s.mu.Unlock()
		return
	}
	s.paused = false
	s.autoPaused = false
	wasQuarantined := s.clearQuarantineLocked()
	s.renewPauseStateChLocked()
	s.queueTrackerEventLocked("started")
	for _, pState := range s.Peers {
		if !pState.Active {
			pState.LastAttempt = time.Time{}
		}
	}
	s.mu.Unlock()
	if logging.Enabled() {
		s.mu.RLock()
		infoHash, name := s.logIdentityLocked()
		s.mu.RUnlock()
		logging.Info("session_resumed",
			logging.String("info_hash", infoHash),
			logging.String("name", name),
		)
	}

	// Signal tracker loop to announce immediately
	select {
	case s.resumeCh <- struct{}{}:
	default:
		// Already signaled
	}
	// The check a quarantine held back runs now.
	if wasQuarantined {
		s.maybeStartVerification()
	}

	if s.OnStateChange != nil {
		s.OnStateChange()
	}
}

// setQuarantinedLocked quarantines a paused session with note (see
// Session.quarantined) and queues every payload piece for rechecking on Resume.
// Caller holds s.mu.
func (s *Session) setQuarantinedLocked(note string) {
	s.quarantined = true
	s.quarantineNote = note
	s.quarantineErr = errors.New(note)
	if !s.metadataMode && s.Storage != nil {
		s.verifyFullScan = false
		s.verifyStarted = false
		s.verifyCheckedBytes = 0
		s.verifyTotalBytes = 0
		s.verifyStartTime = time.Time{}
		for idx := range s.PieceStates {
			s.PieceStates[idx] = PieceUnverified
		}
		// A piece lying entirely in pad files has nothing on disk to distrust.
		s.markPadPiecesCompleteLocked()
		for idx, state := range s.PieceStates {
			if state == PieceUnverified {
				s.verifyTotalBytes += s.Storage.PieceLength(int64(idx))
			}
		}
		s.recomputeNeededLocked()
		s.recomputeStatsLocked()
		s.verifying = s.verifyTotalBytes > 0
		if s.verifying && s.verifyDone == nil {
			s.verifyDone = make(chan struct{})
		}
	}
}

// clearQuarantineLocked lifts a quarantine and reports whether there was one.
// Caller holds s.mu.
func (s *Session) clearQuarantineLocked() bool {
	was := s.quarantined
	s.quarantined = false
	s.quarantineNote = ""
	s.quarantineErr = nil
	return was
}

// IsQuarantined reports whether the session was restored paused after a crash
// attributed to it and has not been resumed since.
func (s *Session) IsQuarantined() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.quarantined
}

// SetFilePriority sets the download priority for a specific file.
func (s *Session) SetFilePriority(fileIndex int, priority FilePriority) {
	s.mu.Lock()
	changed := s.setFilePriorityLocked(fileIndex, priority)
	s.mu.Unlock()

	if changed && s.OnStateChange != nil {
		s.OnStateChange()
	}
}

// setFilePriorityLocked updates the priority of a single file and rebuilds caches.
// Caller holds s.mu. Returns true if the priority actually changed.
func (s *Session) setFilePriorityLocked(fileIndex int, priority FilePriority) bool {
	if fileIndex < 0 || fileIndex >= len(s.filePriorities) {
		return false
	}
	if priority < PrioritySkip || priority > PriorityHigh {
		return false
	}
	if s.isPadFileLocked(fileIndex) {
		return false // pad files hold no payload and stay skipped
	}
	if s.filePriorities[fileIndex] == priority {
		return false
	}
	s.filePriorities[fileIndex] = priority
	s.invalidateStatsRangesLocked()
	s.onFilePriorityChangedLocked()
	return true
}

// applyFilePrioritiesNoRebuild applies priorities to filePriorities without rebuilding caches.
// Caller holds s.mu. Returns true if any priorities actually changed.
func (s *Session) applyFilePrioritiesNoRebuild(prios []FilePriority) bool {
	changed := false
	for i := 0; i < len(s.filePriorities) && i < len(prios); i++ {
		prio := prios[i]
		// A saved list, possibly written by a build that downloaded pad
		// files, never revives one.
		if prio >= PrioritySkip && prio <= PriorityHigh && !s.isPadFileLocked(i) {
			if s.filePriorities[i] != prio {
				s.filePriorities[i] = prio
				changed = true
			}
		}
	}
	if changed {
		s.invalidateStatsRangesLocked()
	}
	return changed
}

// applyFilePrioritiesLocked overlays new priorities up to min(len(s.filePriorities), len(prios)).
// Caller holds s.mu. Returns true if any priorities actually changed.
func (s *Session) applyFilePrioritiesLocked(prios []FilePriority) bool {
	if s.applyFilePrioritiesNoRebuild(prios) {
		s.onFilePriorityChangedLocked()
		return true
	}
	return false
}

// newFilePriorities returns the initial priorities of files: PriorityNormal,
// except PrioritySkip for BEP 47 pad files, whose bytes are never fetched. It
// is built before s.mu is taken, so a many-file torrent never allocates under it.
func newFilePriorities(files []torrent.File) []FilePriority {
	priorities := make([]FilePriority, len(files))
	for i, f := range files {
		if f.Pad {
			priorities[i] = PrioritySkip
		} else {
			priorities[i] = PriorityNormal
		}
	}
	return priorities
}

// installFilePrioritiesLocked installs priorities (from newFilePriorities),
// overlays any valid priority values from s.pendingFilePriorities, and clears
// the pending slice. Caller holds s.mu.
func (s *Session) installFilePrioritiesLocked(priorities []FilePriority) {
	s.filePriorities = priorities
	s.invalidateStatsRangesLocked()
	if len(s.pendingFilePriorities) > 0 {
		s.applyFilePrioritiesNoRebuild(s.pendingFilePriorities)
		s.pendingFilePriorities = nil
	}
}

// onFilePriorityChangedLocked rebuilds the needed-piece set after a file-priority change
// and wakes readers blocked in waitForPiece. A reader parked on a piece that just became
// unwanted (its only overlapping files were set to PrioritySkip) would otherwise sleep
// until the session or reader is closed: per-piece completion signals never fire for a
// piece that will no longer be downloaded. Broadcasting lets such a reader re-evaluate
// isPieceWanted and return the "will not be downloaded" error; readers still waiting on
// wanted pieces harmlessly re-check and resume waiting. Caller holds s.mu.
func (s *Session) onFilePriorityChangedLocked() {
	s.recomputeNeededLocked()
	s.recomputeStatsLocked()
	s.broadcastPieceWaitersLocked()
	// Wake every connection so newly wanted pieces are picked now, and so one
	// that told its peer we were not interested (everything wanted was done)
	// says it is again: a seed does not unchoke us otherwise. Priority changes
	// are user actions or episode-plan steps, never per piece.
	if len(s.neededPieces) > 0 {
		for _, c := range s.activePeers {
			c.Notify()
		}
	}
}

// RecomputeStats recomputes and updates the cached completion stats.
func (s *Session) RecomputeStats() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.recomputeStatsLocked()
}

// GetFilePriorities returns a copy of the current file priorities.
func (s *Session) GetFilePriorities() []FilePriority {
	s.mu.RLock()
	defer s.mu.RUnlock()
	cp := make([]FilePriority, len(s.filePriorities))
	copy(cp, s.filePriorities)
	return cp
}

// SetDownloadLimit sets the download bandwidth limit in bytes/sec. 0 = unlimited.
func (s *Session) SetDownloadLimit(bytesPerSec int64) {
	s.DownloadLimiter.SetLimit(bytesPerSec)
}

// SetUploadLimit sets the upload bandwidth limit in bytes/sec. 0 = unlimited.
func (s *Session) SetUploadLimit(bytesPerSec int64) {
	s.UploadLimiter.SetLimit(bytesPerSec)
}

func (s *Session) reserveDownloadWithRefund(n int) (reserved bool, retryAfter time.Duration, refund func()) {
	localOK, localCharged, localRetry := s.DownloadLimiter.tryReserve(n)
	if !localOK {
		return false, localRetry, nil
	}
	globalCharged := false
	if s.GlobalDownloadLimiter != nil {
		globalOK, charged, globalRetry := s.GlobalDownloadLimiter.tryReserve(n)
		if !globalOK {
			if localCharged {
				s.DownloadLimiter.refund(n)
			}
			return false, globalRetry, nil
		}
		globalCharged = charged
	}
	return true, 0, func() {
		if localCharged {
			s.DownloadLimiter.refund(n)
		}
		if globalCharged && s.GlobalDownloadLimiter != nil {
			s.GlobalDownloadLimiter.refund(n)
		}
	}
}

// reserveUploadWithRefund is the upload-side mirror of reserveDownloadWithRefund: a
// non-blocking attempt to charge n bytes against both the per-session and global
// upload limiters. It never waits, so the caller (uploadPump) keeps the peer message
// loop pumping the download side instead of stalling on a blocking limiter Wait
// (issue #59). On success it returns a refund closure that returns exactly the tokens
// that were actually charged (unlimited limiters charge nothing), so a failed disk
// read or socket write doesn't leak bandwidth. On failure it returns the sooner
// retry hint from whichever limiter was short.
func (s *Session) reserveUploadWithRefund(n int) (reserved bool, retryAfter time.Duration, refund func()) {
	localOK, localCharged, localRetry := s.UploadLimiter.tryReserve(n)
	if !localOK {
		return false, localRetry, nil
	}
	globalCharged := false
	if s.GlobalUploadLimiter != nil {
		globalOK, charged, globalRetry := s.GlobalUploadLimiter.tryReserve(n)
		if !globalOK {
			if localCharged {
				s.UploadLimiter.refund(n)
			}
			return false, globalRetry, nil
		}
		globalCharged = charged
	}
	return true, 0, func() {
		if localCharged {
			s.UploadLimiter.refund(n)
		}
		if globalCharged && s.GlobalUploadLimiter != nil {
			s.GlobalUploadLimiter.refund(n)
		}
	}
}

// SessionPipelineStats summarizes the dynamic request windows across active peers.
type SessionPipelineStats struct {
	ActiveDownloadPeers          int
	TotalOutstandingBlocks       int
	TotalOutstandingBytes        int64
	PipelineBudgetBytes          int64
	PipelineBudgetUsedBytes      int64
	PipelineBudgetHighWaterBytes int64
	AppLimitedPeers              int
	BudgetLimitedPeers           int
	PieceCapLimitedPeers         int
	WriterLimitedPeers           int
}

func (s *Session) PipelineStats() SessionPipelineStats {
	if s.pipelineBudget == nil {
		return SessionPipelineStats{}
	}
	limit, used, highWater := s.pipelineBudget.snapshot()
	stats := SessionPipelineStats{
		PipelineBudgetBytes:          limit,
		PipelineBudgetUsedBytes:      used,
		PipelineBudgetHighWaterBytes: highWater,
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	for _, p := range s.Peers {
		if !p.Active || p.WebSeed {
			continue
		}
		stats.ActiveDownloadPeers++
		stats.TotalOutstandingBlocks += p.OutstandingBlocks
		stats.TotalOutstandingBytes += p.OutstandingBytes
		if p.AppLimited {
			stats.AppLimitedPeers++
		}
		if p.BudgetLimited {
			stats.BudgetLimitedPeers++
		}
		if p.PieceCapLimited {
			stats.PieceCapLimitedPeers++
		}
		if p.WriterLimited {
			stats.WriterLimitedPeers++
		}
	}
	return stats
}

// onMetadataDownloaded handles processing of the downloaded metadata info dictionary.
func (s *Session) onMetadataDownloaded(infoBytes []byte) (err error) {
	keepAccumulator := false
	hashMismatch := false
	defer func() {
		if err != nil && !keepAccumulator {
			// A full assembly that fails the infohash check means the size/blocks we
			// locked onto were bad — most likely a peer that won the race to advertise
			// metadata_size handed us a poisoned (but in-range) value. Discard the whole
			// accumulator, not just the completion flag, so metadataSize resets to 0 and
			// the next peer's advertised size can take over instead of every honest peer
			// being rejected forever by the size-mismatch guard.
			s.mu.Lock()
			if hashMismatch {
				s.noteMetadataRoundFailedLocked(time.Now())
			}
			s.metadataCompleted = false
			s.metadataSize = 0
			s.metadataBuf = nil
			s.metadataPieces = nil
			s.metadataFrom = nil
			s.metadataSizedBy = ""
			s.metadataOwner = nil
			s.metadataRoundBlocks = 0
			s.metadataEpoch++
			s.mu.Unlock()
		}
	}()

	hash := sha1.Sum(infoBytes)
	if hash != s.Torrent.InfoHash {
		hashMismatch = true
		return fmt.Errorf("metadata hash mismatch: expected %x, got %x", s.Torrent.InfoHash, hash)
	}

	// The hash commits to exactly these bytes, so they must be exactly one info
	// dictionary. Wrapping them as "d4:info" + infoBytes + "e" accepted trailing
	// values and kept only the first dict, which no longer matched the magnet's
	// hash yet was served to peers and cached for restore.
	parsed, err := torrent.ParseInfo(infoBytes)
	if err != nil {
		// Every peer serves these same hash-verified bytes, so fetching them again
		// cannot succeed. Stop fetching and leave the session in metadata mode,
		// showing the error, instead of re-downloading up to 16 MiB per new peer.
		err = fmt.Errorf("failed to parse metadata: %w", err)
		keepAccumulator = true
		s.mu.Lock()
		s.metadataCompleted = true
		// metadataSize and metadataPieces stay: a handshake handler that sized
		// its request loop from them before this point still indexes them.
		s.metadataBuf = nil
		s.clearMetadataBlameLocked()
		s.lastErr = err
		s.statusErr = err
		s.closeActivePeersLocked() // the session is metadata-stalled now
		s.broadcastPieceWaitersLocked()
		s.mu.Unlock()
		return err
	}

	// Build everything the session will publish before taking s.mu: a torrent
	// can declare millions of pieces and hundreds of thousands of files.
	fileInfos := storageFileInfos(parsed.Files)
	numPieces := len(parsed.PieceHashes)
	pieceStates := make([]PieceState, numPieces) // all PieceEmpty
	pieceAvailability := make([]int, numPieces)
	priorities := newFilePriorities(parsed.Files)
	mask := newPadMask(parsed.Files, parsed.PieceLength, numPieces)

	s.mu.Lock()
	// A closing session must not start creating files: Close may already have
	// taken the storage it will close.
	if s.closing || s.closed {
		s.mu.Unlock()
		return errSessionClosing
	}
	if !s.metadataMode || s.Storage != nil || s.metadataInitDone != nil {
		s.mu.Unlock()
		// Not this call's metadata to discard: another call owns it.
		keepAccumulator = true
		return errors.New("metadata is already being applied")
	}
	factory := s.storageFactory
	if factory == nil {
		factory = storage.NewStorage
	}
	claimPaths := s.claimPaths
	migratePaths := s.migratePaths
	downloadDirs := append([]string{s.downloadDir}, s.fallbackDownloadDirs...)
	// Close waits on initDone, so the storage built below is either published
	// before Close takes the session's storage or never built at all.
	initDone := make(chan struct{})
	s.metadataInitDone = initDone
	s.mu.Unlock()

	// The factory creates, sizes and stats every file, so it runs without s.mu:
	// under the lock it froze every peer loop and the UI for as long as that took.
	var (
		st            storage.Storage
		chosen        int
		releaseClaims func()
		storageErrors []error
	)
	for index, downloadDir := range downloadDirs {
		// Reserve the payload paths before the factory creates or extends a
		// file another torrent may be using.
		var release func()
		if claimPaths != nil {
			var claimErr error
			if release, claimErr = claimPaths(s.Torrent.InfoHash, downloadDir, fileInfos); claimErr != nil {
				storageErrors = append(storageErrors, fmt.Errorf("%s: %w", downloadDir, claimErr))
				continue
			}
		}
		if migratePaths != nil {
			migratePaths(s.Torrent.InfoHash, downloadDir, parsed.Files)
		}
		candidate, createErr := factory(downloadDir, fileInfos, parsed.PieceLength)
		// Success is decided by the error alone, and a nil pointer boxed in the
		// interface is refused: installing one crashed the first storage call.
		if createErr == nil && !isNilStorage(candidate) {
			st, chosen, releaseClaims = candidate, index, release
			break
		}
		if release != nil {
			release()
		}
		if createErr == nil {
			createErr = errors.New("storage factory returned no storage")
		}
		storageErrors = append(storageErrors, fmt.Errorf("%s: %w", downloadDir, createErr))
	}
	// Read any checkpoint while the storage is still private to this call: it
	// opens every payload file, which under s.mu stalled the peer loops too.
	var (
		resume    storage.ResumeState
		resumeErr error
	)
	if st != nil {
		resume, resumeErr = readResumeState(st, s.Torrent.InfoHash, parsed.PieceHashes)
	}

	s.mu.Lock()
	s.metadataInitDone = nil
	close(initDone)
	if st == nil {
		// Leave the session exactly as it was before the metadata arrived: no
		// pieces and no storage, a state every peer and reader path handles. Sizing
		// PieceStates here would let the first peer Request reach a nil Storage.
		statusErr := fmt.Errorf("failed to initialize storage: %w", errors.Join(storageErrors...))
		s.lastErr = statusErr
		s.statusErr = statusErr
		// The bytes are verified and every peer serves the same ones. Discarding
		// them made each new peer re-send the whole metadata only to fail again,
		// for as long as the files stayed taken or the volume missing. Keep them,
		// stop fetching, and retry the build from them on a backoff.
		keepAccumulator = true
		s.metadataCompleted = true
		s.metadataBuf = nil
		s.clearMetadataBlameLocked()
		s.verifiedMetadata = infoBytes
		s.scheduleMetadataStorageRetryLocked()
		s.closeActivePeersLocked() // the session is metadata-stalled now
		s.broadcastPieceWaitersLocked()
		s.mu.Unlock()
		return statusErr
	}
	if s.closed {
		// Unreachable while Close waits on initDone; never leak the storage.
		s.mu.Unlock()
		_ = st.Close()
		if releaseClaims != nil {
			releaseClaims()
		}
		return errSessionClosing
	}

	// Publish the torrent, its storage and its piece state in one step. A
	// closing session still takes them: Close is waiting to close this storage,
	// and RemoveSession reads the file list only after Close returns.
	s.downloadDir = st.BaseDir()
	if chosen > 0 {
		// Otherwise keep the live list, which may have gained entries meanwhile.
		s.fallbackDownloadDirs = append([]string(nil), downloadDirs[chosen+1:]...)
	}
	s.Torrent.PieceLength = parsed.PieceLength
	s.Torrent.PieceHashes = parsed.PieceHashes
	s.Torrent.Name = parsed.Name
	s.Torrent.Files = parsed.Files
	s.Torrent.InfoBytes = parsed.InfoBytes
	s.Torrent.Private = parsed.Private
	s.padMask = mask
	s.purgeDiscoveryPeersLocked()
	if parsed.Private {
		s.DHT = nil
	}
	s.installFilePrioritiesLocked(priorities)
	s.PieceStates = pieceStates
	s.pieceAvailability = pieceAvailability
	s.Storage = st
	s.invalidateStatsRangesLocked() // new file list and storage
	s.releaseClaims = releaseClaims
	s.statusErr = nil
	// The info dict now lives in Torrent.InfoBytes; the accumulator's copy and
	// any bytes kept for a retry are no longer needed.
	s.metadataBuf = nil
	s.clearMetadataBlameLocked()
	s.verifiedMetadata = nil
	s.metadataRetryDelay = 0
	if s.metadataRetryTimer != nil {
		s.metadataRetryTimer.Stop()
		s.metadataRetryTimer = nil
	}
	closing := s.closing
	storageToVerify := st
	s.mu.Unlock()
	if closing {
		return errSessionClosing
	}

	s.mu.Lock()
	if s.Storage != storageToVerify {
		s.mu.Unlock()
		return fmt.Errorf("storage changed while completing metadata")
	}
	// Install the fast-resume state read above; verification runs in the
	// background (metadata just arrived, so most pieces are not on disk yet and
	// hashing stays off the hot path).
	s.applyResumeStateLocked(resume, resumeErr)
	s.metadataCompleted = true
	s.metadataMode = false
	// An episode plan restored while the file list was unknown applies now.
	s.installPendingSequenceLocked()
	close(s.metadataCompletedCh)
	// Wake every connection so it sends its bitfield and interest now (see
	// runPeerMessageLoop): a seed that has sent all it will before we are
	// interested would otherwise leave the connection idle until the stall
	// reaper or the inactivity drop. Notify never blocks.
	for _, c := range s.activePeers {
		c.Notify()
	}
	s.mu.Unlock()
	s.maybeStartVerification()

	if s.OnStateChange != nil {
		s.OnStateChange()
	}

	return nil
}

// storageFileInfos describes a torrent's files to a storage factory, pad files
// included: they keep the payload offsets in place, but storage never creates
// them.
func storageFileInfos(files []torrent.File) []storage.FileInfo {
	infos := make([]storage.FileInfo, len(files))
	for i, f := range files {
		infos[i] = storage.FileInfo{
			Path:   filepath.Join(f.Path...),
			Length: f.Length,
			Pad:    f.Pad,
		}
	}
	return infos
}

// scheduleMetadataStorageRetryLocked arms the retry of a failed storage build
// from s.verifiedMetadata, doubling the delay each time up to
// metadataStorageRetryMax. Close stops the timer; nothing is armed once it has
// started. Caller holds s.mu.
func (s *Session) scheduleMetadataStorageRetryLocked() {
	if s.closing || s.closed {
		return
	}
	switch {
	case s.metadataRetryDelay <= 0:
		s.metadataRetryDelay = metadataStorageRetryMin
	case s.metadataRetryDelay < metadataStorageRetryMax:
		s.metadataRetryDelay = min(2*s.metadataRetryDelay, metadataStorageRetryMax)
	}
	if s.metadataRetryTimer != nil {
		s.metadataRetryTimer.Stop()
	}
	s.metadataRetryTimer = time.AfterFunc(s.metadataRetryDelay, s.retryMetadataStorage)
}

// retryMetadataStorage builds storage again from the metadata a failed build
// kept. It runs on the retry timer; onMetadataDownloaded re-checks the session
// under s.mu and arms the next retry if the build fails again.
func (s *Session) retryMetadataStorage() {
	defer s.crashGuard("metadata_retry")()
	s.mu.Lock()
	infoBytes := s.verifiedMetadata
	ready := infoBytes != nil && s.metadataMode && s.Storage == nil && !s.closing && !s.closed
	s.mu.Unlock()
	if ready && s.onMetadataDownloaded(infoBytes) == nil {
		// The session dropped and refused every peer while metadata-stalled:
		// let maintenance dial the known ones again at once.
		s.mu.Lock()
		for _, ps := range s.Peers {
			if !ps.Active && !ps.Dialing {
				ps.LastAttempt = time.Time{}
			}
		}
		s.mu.Unlock()
	}
}

// metadataStalledLocked reports whether a magnet has its info dict but cannot
// use it: it failed to parse, or storage could not be built from it (a retry
// is armed). Peers are of no use until that changes, so the session dials
// none, drops the ones it has and refuses new ones, instead of holding shared
// outbound slots with connections that sit idle. Caller holds s.mu (read or
// write).
func (s *Session) metadataStalledLocked() bool {
	return s.metadataMode && s.metadataCompleted && s.statusErr != nil
}

// closeActivePeersLocked closes every active peer connection; each loop's
// disconnect handler then releases it. Caller holds s.mu.
func (s *Session) closeActivePeersLocked() {
	for _, client := range s.activePeers {
		if client.Conn != nil {
			_ = client.Conn.Close()
		}
	}
}

// maxMetadataSuspects bounds the hosts remembered for sizing or feeding a failed
// ut_metadata assembly; metadataSuspectTTL is how long one is remembered.
const (
	maxMetadataSuspects = 64
	metadataSuspectTTL  = time.Hour
)

// Backoff between fetch rounds after consecutive failed assemblies: from the
// second failure in a row, metadataRoundBackoffBase doubling up to
// metadataRoundBackoffMax. Vars so tests can shorten them; treat them as
// constants.
var (
	metadataRoundBackoffBase = 2 * time.Second
	metadataRoundBackoffMax  = time.Minute
)

// noteMetadataRoundFailedLocked blames a ut_metadata assembly that failed the
// infohash check, before the accumulator is discarded. A round fed entirely by
// one host proves that host lied: it is banned and its connections closed. A
// round fed by several cannot be pinned on one of them, so the contributors
// become suspects and later rounds run solo (one connection feeds a whole
// round), which makes the next failure attributable. The host that sized the
// round is a suspect too, as a bogus metadata_size fails whoever supplies the
// blocks. Suspects wait before they may size or own a new round (see
// requestMetadataBlocks), and failures in a row back off new rounds. Loopback
// ("") is never blamed. Caller holds s.mu.
func (s *Session) noteMetadataRoundFailedLocked(now time.Time) {
	// Blocks are attributed only for a whole assembly; one discarded part-way
	// (a round replaced in the meantime) has no complete supplier list.
	complete := len(s.metadataPieces) > 0 && len(s.metadataFrom) == len(s.metadataPieces)
	for _, have := range s.metadataPieces {
		if !have {
			complete = false
			break
		}
	}
	if complete {
		hosts := make(map[string]struct{}, 4)
		for _, host := range s.metadataFrom {
			hosts[host] = struct{}{}
		}
		for host := range hosts {
			s.addMetadataSuspectLocked(host, now)
		}
		if len(hosts) == 1 {
			if host := s.metadataFrom[0]; host != "" {
				s.banHostLocked(host, now)
				s.closeHostConnsLocked(host)
			}
		} else {
			s.metadataSolo = true
		}
	}
	s.addMetadataSuspectLocked(s.metadataSizedBy, now)
	s.metadataFailStreak++
	if s.metadataFailStreak >= 2 {
		s.metadataNextRoundAt = now.Add(metadataRoundBackoff(s.metadataFailStreak))
	}
	s.metadataResetAt = now
}

// metadataRoundBackoff is the pause before a new fetch round after streak
// failed assemblies in a row (streak >= 2).
func metadataRoundBackoff(streak int) time.Duration {
	d := metadataRoundBackoffBase
	for i := 2; i < streak && d < metadataRoundBackoffMax; i++ {
		d *= 2
	}
	return min(d, metadataRoundBackoffMax)
}

// clearMetadataBlameLocked forgets the blame state once the fetched info dict
// passed the infohash check: nobody lied about it. Caller holds s.mu.
func (s *Session) clearMetadataBlameLocked() {
	s.metadataFrom = nil
	s.metadataSolo = false
	s.metadataOwner = nil
	s.metadataSuspects = nil
	s.metadataFailStreak = 0
	s.metadataNextRoundAt = time.Time{}
}

// addMetadataSuspectLocked records host as a suspect of a failed assembly. The
// set holds at most maxMetadataSuspects hosts: expired entries go first, then
// the one recorded longest ago. Caller holds s.mu.
func (s *Session) addMetadataSuspectLocked(host string, now time.Time) {
	if host == "" {
		return
	}
	if _, known := s.metadataSuspects[host]; !known && len(s.metadataSuspects) >= maxMetadataSuspects {
		var oldestHost string
		var oldest time.Time
		for h, at := range s.metadataSuspects {
			if now.Sub(at) >= metadataSuspectTTL {
				delete(s.metadataSuspects, h)
				continue
			}
			if oldestHost == "" || at.Before(oldest) {
				oldestHost, oldest = h, at
			}
		}
		if len(s.metadataSuspects) >= maxMetadataSuspects {
			delete(s.metadataSuspects, oldestHost)
		}
	}
	if s.metadataSuspects == nil {
		s.metadataSuspects = make(map[string]time.Time)
	}
	s.metadataSuspects[host] = now
}

// metadataSuspectLocked reports whether host sized or fed a failed assembly
// within metadataSuspectTTL. Caller holds s.mu (read or write).
func (s *Session) metadataSuspectLocked(host string, now time.Time) bool {
	if host == "" {
		return false
	}
	at, ok := s.metadataSuspects[host]
	return ok && now.Sub(at) < metadataSuspectTTL
}

// metadataFeedSlow reports whether a ut_metadata feed that began at since, has
// taken blocks blocks and last took one at lastBlock has become too slow to
// wait on: nothing for metadataSizeStallTimeout, or, after a first
// metadataSizeStallTimeout of grace, fewer than one block per
// metadataMinBlockPeriod on average. Honest peers deliver a whole info dict in
// seconds, so only a feed dripping blocks to hold on to the round fails this.
func metadataFeedSlow(now, since, lastBlock time.Time, blocks int) bool {
	if now.Sub(lastBlock) >= metadataSizeStallTimeout {
		return true
	}
	elapsed := now.Sub(since)
	return elapsed >= metadataSizeStallTimeout &&
		time.Duration(blocks)*metadataMinBlockPeriod < elapsed-metadataSizeStallTimeout
}
