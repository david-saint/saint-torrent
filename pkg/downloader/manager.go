// Package downloader implements torrent session management, state persistence,
// and speed rate limiting.
package downloader

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"sainttorrent/internal/fsync"
	"sainttorrent/pkg/bencode"
	"sainttorrent/pkg/dht"
	"sainttorrent/pkg/logging"
	"sainttorrent/pkg/mse"
	"sainttorrent/pkg/storage"
	"sainttorrent/pkg/torrent"
	"sainttorrent/pkg/utp"
)

// TorrentManager manages multiple Torrent Session instances, allowing
// control over their lifecycles and enforcing global upload/download rate limits.
type TorrentManager struct {
	mu                    sync.RWMutex
	sessions              map[string]*Session
	globalDownloadLimiter *RateLimiter
	globalUploadLimiter   *RateLimiter
	globalOutboundSlots   chan struct{}
	globalInboundSlots    chan struct{}
	inboundHandshakeSlots chan struct{} // see maxInboundHandshakes
	handshakeSourcesMu    sync.Mutex
	handshakeSources      map[netip.Prefix]int // pre-handshake conns per address block; see admitHandshakeSource
	sourcedHandshakes     int                  // pre-handshake conns counted in handshakeSources
	peerListener          net.Listener
	utpListener           net.Listener
	peerListenPort        uint16
	advertisedPeerPort    uint16
	natGateway            portMapper
	natStarted            bool
	natStatus             NATStatus
	extAddrs              *externalAddrs // our public addresses, shared with sessions
	dht                   *dht.DHT
	utpSocket             *utp.Socket
	encryptionPolicy      mse.Policy
	verifyOnStartup       bool
	storageFactory        storage.Factory
	secretKeys            secretKeyIndex
	ctx                   context.Context
	cancel                context.CancelFunc
	wg                    sync.WaitGroup
	closed                bool

	stateDir    string
	restoring   bool
	startPaused bool // see SetStartPaused
	writeMu     sync.Mutex
	// cacheMu guards the cached .torrent files and unsyncedCache. A cached file
	// is written or rebuilt only while its torrent is registered, and removal
	// deletes it under cacheMu, so neither can bring back a removed torrent's
	// copy. It is separate from writeMu so an add never waits for the syncs of
	// a state save in progress.
	cacheMu sync.Mutex
	// unsyncedCache lists cached .torrent files an add wrote without a sync;
	// the next state save syncs them before session.json.
	unsyncedCache   []string
	saveStateCh     chan struct{}
	saveLoopStarted bool
	failedTorrents  []PersistedTorrent
	// restoreMigrations tallies the files restore moved from their legacy
	// names (see migrateLegacyPaths), for the startup notice.
	restoreMigrations legacyMigrations
	// removing holds the lowercase info-hash of every RemoveSession still
	// deleting state and payload; the channel closes when it finishes. Adds of
	// that hash are refused meanwhile so they cannot open files being deleted.
	removing map[string]chan struct{}

	// pathClaims maps each active torrent's resolved payload paths to the
	// torrents holding them, and sharedClaims holds the cross-seeding ones
	// (see claimPaths). claimMu is a leaf lock: nothing else is taken while it
	// is held.
	claimMu      sync.Mutex
	pathClaims   map[pathClaimKey]pathClaim
	sharedClaims map[sharedClaimKey]int32

	// crash records panics under <stateDir>/crash once persistence is on;
	// sessions get it in AddSession. See crashguard.go.
	crash atomic.Pointer[crashRecorder]
	// The running sentinel (see startRunningSentinel), guarded by sentinelMu.
	// uncleanExit keeps it on Close; see MarkUncleanExit.
	sentinelMu    sync.Mutex
	sentinelPath  string
	sentinelTimer *time.Timer
	sentinelDone  bool
	sentinelRun   uint64 // bumped by each startRunningSentinel
	uncleanExit   atomic.Bool
}

// SetVerifyOnStartup forces full hashing of the torrents restored on this launch,
// distrusting their resume checkpoints. Torrents added later in the same run are
// unaffected: they have nothing restored to distrust, and marking their pieces
// unverified would hide them from the picker until each had been hashed.
// Call before EnablePersistence.
func (m *TorrentManager) SetVerifyOnStartup(force bool) {
	m.mu.Lock()
	m.verifyOnStartup = force
	m.mu.Unlock()
}

// SetEncryptionPolicy configures MSE/PE behavior for all existing and future
// sessions managed by m.
func (m *TorrentManager) SetEncryptionPolicy(policy mse.Policy) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.encryptionPolicy = policy
	for _, sess := range m.sessions {
		sess.mu.Lock()
		sess.EncryptionPolicy = policy
		sess.mu.Unlock()
	}
}

// maxGlobalOutboundPeers caps total concurrent outbound dials across ALL sessions, so a
// user running many torrents at once cannot exhaust file descriptors. It sits above the
// per-session maxOutboundPeers; a dial must hold both a per-session and a global slot.
const maxGlobalOutboundPeers = 500

// maxGlobalInboundPeers caps total concurrent inbound connections across ALL sessions,
// bounding the file descriptors an inbound flood can consume process-wide.
const maxGlobalInboundPeers = 500

// NewTorrentManager creates and initializes a TorrentManager.
func NewTorrentManager() *TorrentManager {
	ctx, cancel := context.WithCancel(context.Background())
	return &TorrentManager{
		sessions:              make(map[string]*Session),
		globalDownloadLimiter: NewRateLimiter(0), // unlimited by default
		globalUploadLimiter:   NewRateLimiter(0), // unlimited by default
		globalOutboundSlots:   make(chan struct{}, maxGlobalOutboundPeers),
		globalInboundSlots:    make(chan struct{}, maxGlobalInboundPeers),
		extAddrs:              newExternalAddrs(),
		inboundHandshakeSlots: make(chan struct{}, maxInboundHandshakes),
		handshakeSources:      make(map[netip.Prefix]int),
		storageFactory:        storage.NewStorage,
		ctx:                   ctx,
		cancel:                cancel,
	}
}

// SetStorageBackend configures the storage backend for future manager-created sessions.
func (m *TorrentManager) SetStorageBackend(backend storage.Backend) error {
	factory, err := storage.FactoryForBackend(backend)
	if err != nil {
		return err
	}
	m.SetStorageFactory(factory)
	return nil
}

// SetStorageFactory configures the storage factory for future manager-created sessions.
func (m *TorrentManager) SetStorageFactory(factory storage.Factory) {
	if factory == nil {
		factory = storage.NewStorage
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.storageFactory = factory
	for _, sess := range m.sessions {
		sess.mu.Lock()
		if sess.Storage == nil {
			sess.storageFactory = factory
		}
		sess.mu.Unlock()
	}
}

// StartDHT starts the global Kademlia DHT client.
func (m *TorrentManager) StartDHT(downloadDir string, listenPort int) error {
	if logging.Enabled() {
		logging.Info("dht_starting",
			logging.String("download_dir", downloadDir),
			logging.Int("listen_port", listenPort),
		)
	}
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.dht != nil {
		return nil
	}
	if m.closed {
		return fmt.Errorf("torrent manager is closed")
	}

	udpSocket, err := utp.NewSocket(listenPort)
	if err != nil {
		if logging.Enabled() {
			logging.Warn("dht_start_failed",
				logging.Int("listen_port", listenPort),
				logging.Err(err),
			)
		}
		return err
	}
	d, err := dht.NewDHTWithConn(downloadDir, udpSocket.DHTConn())
	if err != nil {
		_ = udpSocket.Close()
		if logging.Enabled() {
			logging.Warn("dht_start_failed",
				logging.Int("listen_port", listenPort),
				logging.Err(err),
			)
		}
		return err
	}
	// Set before the listener exists, so no inbound uTP slips in first.
	udpSocket.SetRefuseIncoming(m.peerListener != nil)
	utpListener := udpSocket.Listen()

	m.dht = d
	m.utpSocket = udpSocket
	m.utpListener = utpListener

	// Route discovered peers to sessions
	m.wg.Add(1)
	go func() {
		defer m.wg.Done()
		for {
			select {
			case peer, ok := <-d.PeerChan():
				if !ok {
					return
				}
				m.mu.RLock()
				sess, exists := m.sessions[fmt.Sprintf("%x", peer.InfoHash)]
				self := m.isOwnPeerEndpointLocked(peer.IP, peer.Port)
				m.mu.RUnlock()
				if exists && !self {
					addr := net.JoinHostPort(peer.IP.String(), fmt.Sprintf("%d", peer.Port))
					sess.AddPeerFromDiscovery(addr)
				}
			case <-m.ctx.Done():
				return
			}
		}
	}()
	m.wg.Add(1)
	go m.utpAcceptLoop(utpListener)

	for _, sess := range m.sessions {
		sess.AttachDHT(d)
		sess.attachUTPSocket(udpSocket)
	}

	if logging.Enabled() {
		logging.Info("dht_started",
			logging.Uint16("port", d.Port()),
		)
	}
	return nil
}

// DHT returns the global DHT instance.
func (m *TorrentManager) DHT() *dht.DHT {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.dht
}

// DHTListenPort returns the UDP port used by the global DHT listener.
func (m *TorrentManager) DHTListenPort() uint16 {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.dht == nil {
		return 0
	}
	return m.dht.Port()
}

// ErrRemovalInProgress reports an add of a torrent that RemoveSession is still
// removing. The removal is deleting that torrent's state (and maybe payload),
// so a session added now would lose its files underneath it; retry once the
// removal has returned.
var ErrRemovalInProgress = errors.New("torrent removal in progress")

// AddSession adds a session to the manager. If global rate limiters or DHT are set on the manager,
// they are automatically linked to the session.
//
// If a session already exists for infoHashHex, it is replaced and the replaced session is
// closed (storage, trackers, and lifecycle goroutines released) after the lock is dropped,
// so callers racing to add the same torrent never leak the loser's storage file handles.
//
// It fails with ErrRemovalInProgress while that torrent is being removed; the
// caller still owns sess then and must close it.
func (m *TorrentManager) AddSession(infoHashHex string, sess *Session) error {
	m.mu.Lock()
	if _, removing := m.removing[strings.ToLower(infoHashHex)]; removing {
		m.mu.Unlock()
		return fmt.Errorf("%w: %s", ErrRemovalInProgress, infoHashHex)
	}

	old := m.sessions[infoHashHex]
	if old != nil {
		m.removeSessionSecretLocked(old)
	}
	m.sessions[infoHashHex] = sess
	m.addSessionSecretLocked(sess)
	sess.mu.Lock()
	if sess.AddedAt.IsZero() {
		sess.AddedAt = time.Now()
	}
	sess.GlobalDownloadLimiter = m.globalDownloadLimiter
	sess.GlobalUploadLimiter = m.globalUploadLimiter
	sess.crash.Store(m.crash.Load())
	sess.globalOutboundSlots = m.globalOutboundSlots
	sess.globalInboundSlots = m.globalInboundSlots
	sess.extAddrs = m.extAddrs
	sess.EncryptionPolicy = m.encryptionPolicy
	if sess.storageFactory == nil {
		sess.storageFactory = m.storageFactory
	}
	if sess.claimPaths == nil {
		sess.claimPaths = m.claimPaths
	}
	if sess.migratePaths == nil {
		sess.migratePaths = m.migrateLegacyPaths
	}
	if m.peerListener != nil {
		sess.sharedInbound = true
		sess.Port = m.advertisedPeerPort
	}
	if m.utpSocket != nil {
		sess.utpSocket = m.utpSocket
	}
	sess.mu.Unlock()

	if m.dht != nil {
		sess.AttachDHT(m.dht)
	}
	m.mu.Unlock()

	// Close the replaced session outside m.mu: Close() can invoke sess.OnStateChange
	// (which calls back into m.saveState, taking m.mu) and performs network/lifecycle
	// teardown that must not run while holding the manager lock.
	if old != nil && old != sess {
		// Bound the best-effort stopped announce before Close so an unreachable
		// tracker cannot add the session-level two-second timeout to the racing
		// duplicate-add caller, matching RemoveSession and manager Close teardown.
		m.announceStoppedAll([]*Session{old})
		old.Close()
		old.releasePathClaims()
	}

	if logging.Enabled() {
		name := ""
		if sess != nil && sess.Torrent != nil {
			name = sess.Torrent.Name
		}
		logging.Info("session_added",
			logging.String("info_hash", infoHashHex),
			logging.String("name", name),
		)
	}
	return nil
}

func (m *TorrentManager) addSessionSecretLocked(sess *Session) {
	if sess == nil || sess.Torrent == nil {
		return
	}
	m.secretKeys.add(sess.Torrent.InfoHash)
}

func (m *TorrentManager) removeSessionSecretLocked(sess *Session) {
	if sess == nil || sess.Torrent == nil {
		return
	}
	m.secretKeys.remove(sess.Torrent.InfoHash)
}

// ErrFilesKept reports a removal that went through except that some of the
// torrent's files were kept because another torrent (a cross-seed) still uses
// them. It is not a failure; RemoveSession returns it as a *FilesKeptError.
var ErrFilesKept = errors.New("files kept for another torrent")

// FilesKeptError is what RemoveSession returns when the only thing it did not
// do was delete Kept files another torrent still uses, such as Example.
// errors.Is(err, ErrFilesKept) matches it.
type FilesKeptError struct {
	Kept    int
	Example string
}

func (e *FilesKeptError) Error() string {
	return fmt.Sprintf("kept %d file(s) another torrent still uses, such as %q", e.Kept, e.Example)
}

// Is makes errors.Is(err, ErrFilesKept) report a FilesKeptError.
func (e *FilesKeptError) Is(target error) bool { return target == ErrFilesKept }

// RemoveSession stops the session associated with the given info hash, removes it from the manager,
// and deletes state files. If deleteFiles is true, it also deletes the downloaded files.
// It returns any aggregated errors encountered during the removal process, or a
// *FilesKeptError (errors.Is ErrFilesKept) when the only thing left undone is
// deleting files another torrent still uses.
func (m *TorrentManager) RemoveSession(infoHashHex string, deleteFiles bool) error {
	removalKey := strings.ToLower(infoHashHex)
	m.mu.Lock()
	if _, busy := m.removing[removalKey]; busy {
		m.mu.Unlock()
		return fmt.Errorf("%w: %s", ErrRemovalInProgress, infoHashHex)
	}
	sess, ok := m.sessions[infoHashHex]
	if ok {
		delete(m.sessions, infoHashHex)
		m.removeSessionSecretLocked(sess)
	}
	var newFailed []PersistedTorrent
	failedRemoved := false
	var failedEntry PersistedTorrent
	for _, failed := range m.failedTorrents {
		if !strings.EqualFold(failed.InfoHashHex, infoHashHex) {
			newFailed = append(newFailed, failed)
		} else {
			failedRemoved = true
			failedEntry = failed
		}
	}
	m.failedTorrents = newFailed
	// Registered in the critical section that drops the session, so no add of
	// this hash can land between the two.
	var removalDone chan struct{}
	if ok || failedRemoved {
		removalDone = make(chan struct{})
		if m.removing == nil {
			m.removing = make(map[string]chan struct{})
		}
		m.removing[removalKey] = removalDone
	}
	stateDir := m.stateDir
	m.mu.Unlock()

	if !ok && !failedRemoved {
		return fmt.Errorf("torrent with info hash %s not found", infoHashHex)
	}
	defer func() {
		m.mu.Lock()
		delete(m.removing, removalKey)
		m.mu.Unlock()
		close(removalDone)
	}()
	if logging.Enabled() {
		logging.Info("session_removing",
			logging.String("info_hash", infoHashHex),
			logging.Bool("delete_files", deleteFiles),
			logging.Bool("active_session", ok),
		)
	}

	var downloadDir string
	var torrentFiles []torrent.File
	var infoHash [20]byte
	var errs []error
	var kept *FilesKeptError

	// 1. Close session if active (this will block until all goroutines exit)
	if ok {
		// Bound the best-effort stopped announce before Close so an unreachable
		// tracker cannot add the session-level two-second timeout to deletion.
		m.announceStoppedAll([]*Session{sess})
		sess.Close()
		// Read the file list only now: metadata that completed while the session
		// was closing is published before Close returns.
		sess.mu.RLock()
		if sess.Storage != nil {
			downloadDir = sess.Storage.BaseDir()
		} else {
			downloadDir = sess.downloadDir
		}
		if sess.Torrent != nil {
			torrentFiles = sess.Torrent.Files
			infoHash = sess.Torrent.InfoHash
		}
		sess.mu.RUnlock()
	} else {
		downloadDir = failedEntry.DownloadDir
		if decoded, err := hex.DecodeString(removalKey); err == nil && len(decoded) == len(infoHash) {
			copy(infoHash[:], decoded)
		}
	}

	// 2. Delete the fast-resume state file
	if downloadDir != "" {
		resumePath := filepath.Join(downloadDir, "."+infoHashHex+".state")
		if err := os.Remove(resumePath); err != nil && !os.IsNotExist(err) {
			errs = append(errs, fmt.Errorf("failed to delete fast-resume state file: %w", err))
		}
	}

	// 3. Delete downloaded files if requested
	if deleteFiles {
		// For failed restoration entries, try to parse the cached torrent file if files list is empty
		if failedRemoved && len(torrentFiles) == 0 && stateDir != "" {
			cachedPath := filepath.Join(stateDir, "torrents", infoHashHex+".torrent")
			if tor, _, err := loadTorrentFile(cachedPath, infoHashHex); err == nil {
				torrentFiles = tor.Files
			} else if os.IsNotExist(err) {
				errs = append(errs, fmt.Errorf("cannot delete files: cached torrent file is missing"))
			} else {
				errs = append(errs, fmt.Errorf("failed to load cached torrent file for file list: %w", err))
			}
		}

		if downloadDir == "" {
			errs = append(errs, fmt.Errorf("cannot delete files: download directory is empty"))
		} else if len(torrentFiles) > 0 {
			var deleteErr error
			kept, deleteErr = m.deletePayload(infoHash, downloadDir, torrentFiles)
			if deleteErr != nil {
				errs = append(errs, deleteErr)
			}
		}
	}

	// Only now, with the payload deleted or deliberately kept, may another
	// torrent take its paths.
	if ok {
		sess.releasePathClaims()
	}

	// 4. Delete the cached .torrent file under cacheMu. A state save that
	// snapshotted sessions before removal rebuilds a missing copy only while the
	// torrent is still registered, checked under cacheMu (see ensureCachedTorrent),
	// so it cannot bring this one back.
	if stateDir != "" {
		cachedPath := filepath.Join(stateDir, "torrents", infoHashHex+".torrent")
		m.cacheMu.Lock()
		err := os.Remove(cachedPath)
		m.cacheMu.Unlock()
		if err != nil && !os.IsNotExist(err) {
			errs = append(errs, fmt.Errorf("failed to delete cached torrent file: %w", err))
		}
	}

	if err := m.saveState(); err != nil {
		errs = append(errs, fmt.Errorf("failed to save manager state: %w", err))
	}

	if len(errs) > 0 {
		var errStrs []string
		for _, e := range errs {
			errStrs = append(errStrs, e.Error())
		}
		if kept != nil {
			// Not an error in itself, but worth saying next to the real ones.
			errStrs = append(errStrs, kept.Error())
		}
		err := fmt.Errorf("removal completed with errors: %s", strings.Join(errStrs, "; "))
		if logging.Enabled() {
			logging.Warn("session_remove_failed",
				logging.String("info_hash", infoHashHex),
				logging.Err(err),
			)
		}
		return err
	}

	if logging.Enabled() {
		logging.Info("session_removed",
			logging.String("info_hash", infoHashHex),
			logging.Bool("delete_files", deleteFiles),
			logging.Bool("files_kept", kept != nil),
		)
	}
	if kept != nil {
		return kept
	}
	return nil
}

// deletePayload deletes a removed torrent's files under downloadDir through
// storage.RemoveFiles, which anchors every step to a handle on the download
// directory: a symlink or Windows junction planted in the tree, or a
// directory swapped for one mid-removal, cannot redirect the delete. Files
// another active torrent uses are kept and reported in kept (nil when none
// were); err reports a failed delete.
func (m *TorrentManager) deletePayload(infoHash [20]byte, downloadDir string, files []torrent.File) (kept *FilesKeptError, err error) {
	relPaths := make([]string, 0, len(files))
	for _, f := range files {
		if !f.Pad { // never created, so never deleted: a real file may sit there
			relPaths = append(relPaths, filepath.Join(f.Path...))
		}
	}
	// The paths deleted stay reserved until the delete is done, so no torrent
	// can be added on them meanwhile.
	free, keptPaths, release := m.claimFreePaths(infoHash, downloadDir, relPaths)
	defer release()

	if len(keptPaths) > 0 {
		kept = &FilesKeptError{Kept: len(keptPaths), Example: keptPaths[0]}
	}
	claimMetadata := func(paths []string) (bool, func()) {
		return m.claimAllFreePaths(infoHash, downloadDir, paths)
	}
	if _, removeErr := storage.RemoveFilesWithMetadataClaimer(downloadDir, free, claimMetadata); removeErr != nil {
		err = fmt.Errorf("failed to delete files: %w", removeErr)
	}
	return kept, err
}

// GetSession retrieves a session by its info hash hex string.
func (m *TorrentManager) GetSession(infoHashHex string) *Session {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.sessions[infoHashHex]
}

// ListSessions returns a slice of all managed sessions, stably sorted.
func (m *TorrentManager) ListSessions() []*Session {
	m.mu.RLock()
	list := make([]*Session, 0, len(m.sessions))
	for _, sess := range m.sessions {
		list = append(list, sess)
	}
	m.mu.RUnlock()

	type sortKey struct {
		sess        *Session
		statusScore int
		addedAt     time.Time
		name        string
		infoHashHex string
	}

	keys := make([]sortKey, len(list))
	for i, sess := range list {
		snap := sess.GetSortSnapshot()
		keys[i] = sortKey{
			sess:        sess,
			statusScore: snap.StatusScore,
			addedAt:     snap.AddedAt,
			name:        snap.Name,
			infoHashHex: snap.InfoHashHex,
		}
	}

	sort.Slice(keys, func(i, j int) bool {
		ki, kj := keys[i], keys[j]
		if ki.statusScore != kj.statusScore {
			return ki.statusScore < kj.statusScore
		}
		if !ki.addedAt.Equal(kj.addedAt) {
			return ki.addedAt.Before(kj.addedAt)
		}
		nameI := strings.ToLower(ki.name)
		nameJ := strings.ToLower(kj.name)
		if nameI != nameJ {
			return nameI < nameJ
		}
		return ki.infoHashHex < kj.infoHashHex
	})

	for i, k := range keys {
		list[i] = k.sess
	}

	return list
}

// PauseAll pauses all managed sessions.
func (m *TorrentManager) PauseAll() {
	m.mu.RLock()
	sessions := make([]*Session, 0, len(m.sessions))
	for _, sess := range m.sessions {
		sessions = append(sessions, sess)
	}
	m.mu.RUnlock()

	for _, sess := range sessions {
		sess.Pause()
	}
}

// ResumeAll resumes all managed sessions.
func (m *TorrentManager) ResumeAll() {
	m.mu.RLock()
	sessions := make([]*Session, 0, len(m.sessions))
	for _, sess := range m.sessions {
		sessions = append(sessions, sess)
	}
	m.mu.RUnlock()

	for _, sess := range sessions {
		sess.Resume()
	}
}

// SetGlobalDownloadLimit updates the global download bandwidth limit in bytes/sec. 0 = unlimited.
func (m *TorrentManager) SetGlobalDownloadLimit(bytesPerSec int64) {
	m.globalDownloadLimiter.SetLimit(bytesPerSec)
	m.requestSaveState()
}

// SetGlobalUploadLimit updates the global upload bandwidth limit in bytes/sec. 0 = unlimited.
func (m *TorrentManager) SetGlobalUploadLimit(bytesPerSec int64) {
	m.globalUploadLimiter.SetLimit(bytesPerSec)
	m.requestSaveState()
}

// GlobalDownloadLimit returns the current global download limit in bytes/sec.
func (m *TorrentManager) GlobalDownloadLimit() int64 {
	return m.globalDownloadLimiter.Limit()
}

// GlobalUploadLimit returns the current global upload limit in bytes/sec.
func (m *TorrentManager) GlobalUploadLimit() int64 {
	return m.globalUploadLimiter.Limit()
}

// Close closes all managed sessions.
func (m *TorrentManager) Close() {
	if logging.Enabled() {
		logging.Info("manager_closing")
	}
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return
	}
	m.closed = true
	m.cancel()
	peerListener := m.peerListener
	m.peerListener = nil
	utpListener := m.utpListener
	m.utpListener = nil
	m.mu.Unlock()
	if peerListener != nil {
		_ = peerListener.Close()
	}
	if utpListener != nil {
		_ = utpListener.Close()
	}

	m.saveStateInternal(true)
	// The state is saved: from here this run counts as a clean exit, even if
	// the teardown below overruns the CLI's forced-exit deadline.
	m.finishRunningSentinel()

	m.mu.Lock()
	sessions := make([]*Session, 0, len(m.sessions))
	for _, sess := range m.sessions {
		sessions = append(sessions, sess)
	}
	m.sessions = make(map[string]*Session)
	m.secretKeys.clear()
	d := m.dht
	m.dht = nil
	udpSocket := m.utpSocket
	m.utpSocket = nil
	m.mu.Unlock()

	// H1: best-effort, parallel, bounded "stopped" announces. Pre-marks every session as
	// announced so the per-session Close() below never re-attempts a blocking announce.
	m.announceStoppedAll(sessions)

	// H2: close sessions concurrently — teardown becomes ~max(session) instead of the sum.
	var closeWG sync.WaitGroup
	for _, sess := range sessions {
		closeWG.Add(1)
		go func(s *Session) {
			defer closeWG.Done()
			s.Close()
		}(sess)
	}
	closeWG.Wait()
	for _, sess := range sessions {
		sess.releasePathClaims()
	}

	if d != nil {
		d.Close()
	}
	if udpSocket != nil {
		_ = udpSocket.Close()
	}
	m.wg.Wait()
}

// stopAnnounceBudget bounds how long shutdown waits for "stopped" tracker announces.
// Responsive trackers answer well within this; a dead one can't stall the exit.
const stopAnnounceBudget = 750 * time.Millisecond

// announceStoppedAll fires "stopped" to every started session's trackers concurrently and
// waits at most stopAnnounceBudget. It is best-effort: a slow or dead tracker can never
// delay shutdown. Every started session is then marked announced so the subsequent
// per-session Close() does not re-attempt a (potentially blocking) announce.
func (m *TorrentManager) announceStoppedAll(sessions []*Session) {
	ctx, cancel := context.WithTimeout(context.Background(), stopAnnounceBudget)
	defer cancel()

	var wg sync.WaitGroup
	for _, sess := range sessions {
		sess.mu.RLock()
		started := sess.started
		already := sess.stoppedAnnounced
		sess.mu.RUnlock()
		if !started || already {
			continue
		}
		wg.Add(1)
		go func(s *Session) {
			defer wg.Done()
			_ = s.announceWithEvent(ctx, "stopped")
		}(sess)
	}

	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-ctx.Done():
	}

	for _, sess := range sessions {
		sess.mu.Lock()
		if sess.started {
			sess.stoppedAnnounced = true
		}
		sess.mu.Unlock()
	}
}

// AddMagnet parses a magnet URI and adds it to the manager as a metadata session.
func (m *TorrentManager) AddMagnet(uri string, downloadDir string) (*Session, error) {
	return m.addMagnet(uri, downloadDir, false)
}

// addMagnet is AddMagnet for a torrent already known to be private (BEP 27):
// the session is private from the start, so it never uses DHT or PEX while it
// fetches metadata. Metadata, once it arrives, is authoritative.
func (m *TorrentManager) addMagnet(uri string, downloadDir string, private bool) (*Session, error) {
	mag, err := torrent.ParseMagnet(uri)
	if err != nil {
		return nil, err
	}

	absDir, err := filepath.Abs(downloadDir)
	if err == nil {
		downloadDir = absDir
	}

	m.mu.Lock()
	infoHashHex := fmt.Sprintf("%x", mag.InfoHash)
	if s, exists := m.sessions[infoHashHex]; exists {
		m.mu.Unlock()
		return s, nil
	}
	if _, removing := m.removing[infoHashHex]; removing {
		m.mu.Unlock()
		return nil, fmt.Errorf("%w: %s", ErrRemovalInProgress, infoHashHex)
	}
	verifyOnStartup := m.verifyOnStartup && m.restoring
	storageFactory := m.storageFactory
	if storageFactory == nil {
		storageFactory = storage.NewStorage
	}
	m.mu.Unlock()

	tor := &torrent.Torrent{
		InfoHash: mag.InfoHash,
		Name:     mag.Name,
		Trackers: mag.Trackers,
		Private:  private,
	}
	if tor.Name == "" {
		tor.Name = fmt.Sprintf("magnet-%x", mag.InfoHash[:6])
	}

	var peerID [20]byte
	copy(peerID[:8], "-ST0001-")
	_, _ = rand.Read(peerID[8:])

	sess, err := newSession(tor, nil, peerID, m.AdvertisedPeerPort(), downloadDir, verifyOnStartup)
	if err != nil {
		return nil, err
	}
	sess.storageFactory = storageFactory

	sess.MagnetURI = uri
	sess.OnStateChange = func() {
		m.requestSaveState()
	}

	if err := m.AddSession(infoHashHex, sess); err != nil {
		sess.Close()
		return nil, err
	}
	// The save runs on the state-save goroutine: a durable write here made the
	// caller, often the TUI, wait on two file syncs (F_FULLFSYNC on macOS),
	// which take seconds while other torrents keep the disk busy. Close saves
	// once more, so only a crash in the next moment can drop this add.
	m.requestSaveState()

	return sess, nil
}

// AddTorrentFile parses a bencoded torrent file and adds it to the manager.
func (m *TorrentManager) AddTorrentFile(torrentPath string, downloadDir string) (*Session, error) {
	sess, _, err := m.addTorrentFile(torrentPath, downloadDir, "")
	return sess, err
}

// errCachedTorrentMismatch reports a cached .torrent whose info-hash is not the
// one it was cached under.
var errCachedTorrentMismatch = errors.New("cached torrent does not match its info hash")

// torrentParseError is a .torrent that was read but does not parse. Parsing
// the same bytes again fails the same way, so restore does not retry it.
type torrentParseError struct{ err error }

func (e torrentParseError) Error() string { return e.err.Error() }
func (e torrentParseError) Unwrap() error { return e.err }

func isTorrentParseError(err error) bool {
	var parseErr torrentParseError
	return errors.As(err, &parseErr)
}

// loadTorrentFile reads and parses a .torrent. When wantHashHex is set, the
// torrent must have that info-hash: a cached copy is trusted only for the
// torrent it was saved for.
func loadTorrentFile(torrentPath, wantHashHex string) (*torrent.Torrent, []byte, error) {
	torrentData, err := torrent.ReadFile(torrentPath)
	if err != nil {
		return nil, nil, err
	}
	tor, err := torrent.Parse(torrentData)
	if err != nil {
		return nil, nil, torrentParseError{err}
	}
	if wantHashHex != "" && !strings.EqualFold(fmt.Sprintf("%x", tor.InfoHash), wantHashHex) {
		return nil, nil, fmt.Errorf("%w: %s holds %x, want %s", errCachedTorrentMismatch, torrentPath, tor.InfoHash, wantHashHex)
	}
	return tor, torrentData, nil
}

// addTorrentFile is AddTorrentFile that can require the info-hash (see
// loadTorrentFile). It also returns the parsed torrent whenever parsing
// succeeded, so a caller can still learn about a torrent whose add failed.
func (m *TorrentManager) addTorrentFile(torrentPath, downloadDir, wantHashHex string) (*Session, *torrent.Torrent, error) {
	tor, torrentData, err := loadTorrentFile(torrentPath, wantHashHex)
	if err != nil {
		return nil, nil, err
	}
	sess, err := m.addParsedTorrent(tor, torrentData, torrentPath, downloadDir)
	return sess, tor, err
}

func (m *TorrentManager) addParsedTorrent(tor *torrent.Torrent, torrentData []byte, torrentPath, downloadDir string) (*Session, error) {
	absDir, err := filepath.Abs(downloadDir)
	if err == nil {
		downloadDir = absDir
	}

	m.mu.Lock()
	infoHashHex := fmt.Sprintf("%x", tor.InfoHash)
	if s, exists := m.sessions[infoHashHex]; exists {
		m.mu.Unlock()
		return s, nil
	}
	if _, removing := m.removing[infoHashHex]; removing {
		m.mu.Unlock()
		return nil, fmt.Errorf("%w: %s", ErrRemovalInProgress, infoHashHex)
	}
	restoreAdd := m.restoring
	verifyOnStartup := m.verifyOnStartup && restoreAdd
	storageFactory := m.storageFactory
	if storageFactory == nil {
		storageFactory = storage.NewStorage
	}
	m.mu.Unlock()

	// Prepare storage files
	files := storageFileInfos(tor.Files)

	// Reserve the payload paths before the factory creates or extends a file
	// another torrent may be using.
	releaseClaims, err := m.claimPaths(tor.InfoHash, downloadDir, files)
	if err != nil {
		return nil, err
	}
	// Files an older version wrote under their pre-sanitizer names move to
	// the current ones before the factory would create them empty.
	if moved := m.migrateLegacyPaths(tor.InfoHash, downloadDir, tor.Files); moved > 0 && restoreAdd {
		m.noteRestoreMigration(tor.Name, moved)
	}
	st, err := storageFactory(downloadDir, files, tor.PieceLength)
	if err == nil && isNilStorage(st) {
		err = errors.New("storage factory returned no storage")
	}
	if err != nil {
		releaseClaims()
		return nil, err
	}

	var peerID [20]byte
	copy(peerID[:8], "-ST0001-")
	_, _ = rand.Read(peerID[8:])

	sess, err := newSession(tor, st, peerID, m.AdvertisedPeerPort(), downloadDir, verifyOnStartup)
	if err != nil {
		st.Close()
		releaseClaims()
		return nil, err
	}
	sess.storageFactory = storageFactory
	sess.releaseClaims = releaseClaims

	sess.OnStateChange = func() {
		m.requestSaveState()
	}

	if err := m.AddSession(infoHashHex, sess); err != nil {
		sess.Close()
		sess.releasePathClaims()
		return nil, err
	}

	// Cached only once the add stands: a refused add must not leave a copy that
	// the removal it raced has already deleted. A saveState in between rebuilds
	// the copy from the info dict, and this write then replaces it.
	m.mu.Lock()
	stateDir := m.stateDir
	restoring := m.restoring
	m.mu.Unlock()

	if stateDir != "" && !restoring {
		destPath := filepath.Join(stateDir, "torrents", infoHashHex+".torrent")
		if torrentPath != destPath {
			// Written unsynced so the caller never waits on the disk (see
			// addMagnet). The state save syncs it before the session.json that
			// lists the torrent, keeping the durable pair consistent; if this
			// write fails, that save rebuilds the copy from the info dict.
			m.cacheMu.Lock()
			if m.sessionRegistered(infoHashHex, sess) && replaceFileNoSync(destPath, torrentData) == nil {
				m.unsyncedCache = append(m.unsyncedCache, destPath)
			}
			m.cacheMu.Unlock()
		}
	}
	m.requestSaveState()

	return sess, nil
}

type PersistedTorrent struct {
	InfoHashHex          string         `json:"info_hash_hex"`
	MagnetURI            string         `json:"magnet_uri,omitempty"`
	DownloadDir          string         `json:"download_dir"`
	FallbackDownloadDirs []string       `json:"fallback_download_dirs,omitempty"`
	Paused               bool           `json:"paused"`
	FilePriorities       []FilePriority `json:"file_priorities,omitempty"`
	AddedAt              *time.Time     `json:"added_at,omitempty"`
	// Sequence is the torrent's episode plan (episode batches), if any.
	Sequence *SequencePlan `json:"sequence,omitempty"`
	// Private records BEP 27, so a restore that falls back to the magnet URI
	// keeps the torrent off DHT and PEX.
	Private bool `json:"private,omitempty"`
	// Quarantined marks a torrent a crash was attributed to; it is restored
	// paused and unchecked, with CrashNote as its error, on every start until
	// the user resumes it. CrashComponent is set only on an entry that is not
	// loaded at all because it crashed saintTorrent while being restored
	// ("restore"); --start-paused loads it.
	Quarantined    bool   `json:"quarantined,omitempty"`
	CrashNote      string `json:"crash_note,omitempty"`
	CrashComponent string `json:"crash_component,omitempty"`
	// Name is the torrent's name when it was last saved. It names an entry
	// that is not loaded without parsing what may have crashed.
	Name string `json:"name,omitempty"`
}

type PersistedState struct {
	Version             int                `json:"version"`
	GlobalDownloadLimit int64              `json:"global_download_limit"`
	GlobalUploadLimit   int64              `json:"global_upload_limit"`
	Torrents            []PersistedTorrent `json:"torrents"`
}

func (m *TorrentManager) getSnapshotLocked() PersistedState {
	state := PersistedState{
		Version:             1,
		GlobalDownloadLimit: m.globalDownloadLimiter.Limit(),
		GlobalUploadLimit:   m.globalUploadLimiter.Limit(),
		Torrents:            nil,
	}

	for _, sess := range m.sessions {
		sess.mu.RLock()
		infoHashHex := fmt.Sprintf("%x", sess.Torrent.InfoHash)
		var priorities []FilePriority
		if len(sess.filePriorities) > 0 {
			priorities = make([]FilePriority, len(sess.filePriorities))
			copy(priorities, sess.filePriorities)
		} else if len(sess.pendingFilePriorities) > 0 {
			priorities = make([]FilePriority, len(sess.pendingFilePriorities))
			copy(priorities, sess.pendingFilePriorities)
		}
		magnetURI := sess.MagnetURI
		downloadDir := sess.downloadDir
		fallbackDownloadDirs := append([]string(nil), sess.fallbackDownloadDirs...)
		// A pause this start applied to every torrent is not the user's:
		// persist the torrent's own state (see Session.autoPaused).
		paused := sess.paused && !sess.autoPaused
		addedAt := sess.AddedAt
		name := sess.Torrent.Name
		private := sess.Torrent.Private
		quarantined := sess.quarantined
		crashNote := sess.quarantineNote
		sequence := sess.sequence.Clone()
		if sequence == nil {
			sequence = sess.pendingSequence.Clone()
		}
		sess.mu.RUnlock()

		var addedAtPtr *time.Time
		if !addedAt.IsZero() {
			addedAtCopy := addedAt
			addedAtPtr = &addedAtCopy
		}

		state.Torrents = append(state.Torrents, PersistedTorrent{
			InfoHashHex:          infoHashHex,
			Name:                 name,
			MagnetURI:            magnetURI,
			DownloadDir:          downloadDir,
			FallbackDownloadDirs: fallbackDownloadDirs,
			Paused:               paused,
			FilePriorities:       priorities,
			AddedAt:              addedAtPtr,
			Private:              private,
			Quarantined:          quarantined,
			CrashNote:            crashNote,
			Sequence:             sequence,
		})
	}

	state.Torrents = append(state.Torrents, m.failedTorrents...)

	return state
}

func (m *TorrentManager) saveState() error {
	return m.saveStateInternal(false)
}

// requestSaveState schedules an asynchronous, coalesced session.json write so
// interactive controls (Pause, Resume, SetFilePriority, speed limits) and peer
// metadata callbacks never block on F_FULLFSYNC or writeMu contention.
func (m *TorrentManager) requestSaveState() {
	m.mu.Lock()
	if m.stateDir == "" || m.restoring || m.closed {
		m.mu.Unlock()
		return
	}
	if m.saveStateCh == nil {
		m.saveStateCh = make(chan struct{}, 1)
	}
	if !m.saveLoopStarted {
		m.saveLoopStarted = true
		m.wg.Add(1)
		go m.stateSaveLoop()
	}
	ch := m.saveStateCh
	m.mu.Unlock()

	select {
	case ch <- struct{}{}:
	default:
	}
}

func (m *TorrentManager) stateSaveLoop() {
	defer m.wg.Done()
	for {
		select {
		case <-m.ctx.Done():
			return
		case <-m.saveStateCh:
			_ = m.saveStateInternal(false)
		}
	}
}

func (m *TorrentManager) saveStateInternal(allowClosed bool) error {
	m.writeMu.Lock()
	defer m.writeMu.Unlock()

	// A read lock is enough: writeMu already serializes saves, and nothing here
	// changes the manager. Holding m.mu exclusively while each session's lock is
	// taken in turn made one busy session stall every m.mu reader meanwhile,
	// including inbound handshake routing for every torrent and the TUI.
	m.mu.RLock()
	if m.stateDir == "" || m.restoring || (m.closed && !allowClosed) {
		m.mu.RUnlock()
		return nil
	}
	state := m.getSnapshotLocked()
	stateDir := m.stateDir

	type checkItem struct {
		infoHashHex string
		torrent     *torrent.Torrent
		metadata    bool
	}
	var items []checkItem
	for _, sess := range m.sessions {
		sess.mu.RLock()
		tor := sess.Torrent
		inMetadata := sess.metadataMode
		var infoBytesCopy []byte
		if tor != nil && len(tor.InfoBytes) > 0 {
			infoBytesCopy = make([]byte, len(tor.InfoBytes))
			copy(infoBytesCopy, tor.InfoBytes)
		}
		var torCopy *torrent.Torrent
		if tor != nil {
			torCopy = &torrent.Torrent{
				Announce:  tor.Announce,
				Trackers:  append([]string(nil), tor.Trackers...),
				InfoHash:  tor.InfoHash,
				InfoBytes: infoBytesCopy,
			}
		}
		sess.mu.RUnlock()

		if torCopy != nil {
			items = append(items, checkItem{
				infoHashHex: fmt.Sprintf("%x", torCopy.InfoHash),
				torrent:     torCopy,
				metadata:    inMetadata,
			})
		}
	}
	m.mu.RUnlock()

	var errs []error
	for _, item := range items {
		if !item.metadata {
			if err := m.ensureCachedTorrent(stateDir, item.infoHashHex, item.torrent); err != nil {
				errs = append(errs, err)
			}
		}
	}

	// Sync what adds wrote unsynced before the session.json that lists them.
	m.cacheMu.Lock()
	unsynced := m.unsyncedCache
	m.unsyncedCache = nil
	m.cacheMu.Unlock()
	syncCachedTorrents(unsynced)

	if err := atomicWriteState(stateDir, state); err != nil {
		errs = append(errs, fmt.Errorf("failed to write session state: %w", err))
	}
	return errors.Join(errs...)
}

// sessionRegistered reports whether sess is the session registered under
// infoHashHex; with sess nil, whether any is.
func (m *TorrentManager) sessionRegistered(infoHashHex string, sess *Session) bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	registered, ok := m.sessions[infoHashHex]
	return ok && (sess == nil || registered == sess)
}

// ensureCachedTorrent rebuilds a missing cached .torrent from the info dict,
// unless the torrent has been removed since the caller's snapshot.
func (m *TorrentManager) ensureCachedTorrent(stateDir, infoHashHex string, tor *torrent.Torrent) error {
	cachedPath := filepath.Join(stateDir, "torrents", infoHashHex+".torrent")
	m.cacheMu.Lock()
	defer m.cacheMu.Unlock()
	_, err := os.Stat(cachedPath)
	switch {
	case err == nil:
		return nil
	case !os.IsNotExist(err):
		return fmt.Errorf("failed to inspect cached torrent %s: %w", infoHashHex, err)
	case !m.sessionRegistered(infoHashHex, nil):
		return nil
	}
	if err := reconstructAndWriteTorrent(stateDir, infoHashHex, tor); err != nil {
		return fmt.Errorf("failed to write cached torrent %s: %w", infoHashHex, err)
	}
	return nil
}

func reconstructAndWriteTorrent(stateDir string, infoHashHex string, tor *torrent.Torrent) error {
	var buf bytes.Buffer
	buf.WriteByte('d')

	announce := tor.Announce
	if announce == "" && len(tor.Trackers) > 0 {
		announce = tor.Trackers[0]
	}

	// 1. announce
	if announce != "" {
		buf.WriteString("8:announce")
		announceBencoded, err := bencode.Marshal(announce)
		if err != nil {
			return err
		}
		buf.Write(announceBencoded)
	}

	// 2. announce-list
	if len(tor.Trackers) > 0 {
		buf.WriteString("13:announce-list")
		var trackersList [][]string
		for _, tr := range tor.Trackers {
			trackersList = append(trackersList, []string{tr})
		}
		trackersListBencoded, err := bencode.Marshal(trackersList)
		if err != nil {
			return err
		}
		buf.Write(trackersListBencoded)
	}

	// 3. info
	buf.WriteString("4:info")
	buf.Write(tor.InfoBytes)

	buf.WriteByte('e')

	destPath := filepath.Join(stateDir, "torrents", infoHashHex+".torrent")
	return atomicWriteFile(destPath, buf.Bytes())
}

func atomicWriteState(stateDir string, state PersistedState) error {
	data, err := json.MarshalIndent(state, "", "  ")
	if err != nil {
		return err
	}

	statePath := filepath.Join(stateDir, "session.json")
	return atomicWriteFile(statePath, data)
}

// atomicWriteFile replaces destPath with data, readable by the owner only:
// cached .torrent files carry private-tracker passkeys and session.json lists
// every torrent. The temporary file comes from os.CreateTemp (a fresh random
// name opened O_EXCL with mode 0600) next to destPath, so the write never goes
// through a name or symlink someone else planted. The file and its directory
// are synced, so the new contents survive a power loss.
func atomicWriteFile(destPath string, data []byte) error {
	return replaceFile(destPath, data, true)
}

// replaceFileNoSync is atomicWriteFile without the file and directory syncs:
// the new contents survive the process dying, since the page cache outlives
// it, but not necessarily a power loss. It is for files that only need to
// outlive this process, where the syncs would cost startup milliseconds (tens
// of them on macOS, where File.Sync is F_FULLFSYNC).
func replaceFileNoSync(destPath string, data []byte) error {
	return replaceFile(destPath, data, false)
}

// fileSyncHook, when set, is called with the destination of each file
// replaceFile syncs. Tests use it to see which writes are durable.
var fileSyncHook atomic.Pointer[func(destPath string)]

func replaceFile(destPath string, data []byte, durable bool) error {
	f, err := os.CreateTemp(filepath.Dir(destPath), "."+filepath.Base(destPath)+".tmp-*")
	if err != nil {
		return err
	}
	tmpPath := f.Name()
	renamed := false
	defer func() {
		if !renamed {
			_ = f.Close()
			_ = os.Remove(tmpPath)
		}
	}()

	if _, err := f.Write(data); err != nil {
		return err
	}
	if durable {
		if hook := fileSyncHook.Load(); hook != nil {
			(*hook)(destPath)
		}
		if err := fsync.File(f); err != nil {
			return err
		}
	}
	if err := f.Close(); err != nil {
		return err
	}

	if err := os.Rename(tmpPath, destPath); err != nil {
		return err
	}
	renamed = true

	if durable {
		syncDir(filepath.Dir(destPath))
	}

	return nil
}

// syncDir syncs a directory so the renames in it survive a power loss. It is
// best-effort: some platforms and filesystems refuse to sync a directory.
func syncDir(path string) {
	if dir, err := os.Open(path); err == nil {
		_ = fsync.File(dir)
		dir.Close()
	}
}

// syncCachedTorrents makes the cached .torrent files an add wrote unsynced
// durable, then their directories, so a session.json written after it never
// durably lists a torrent whose cached copy a power loss could still lose. A
// file a removal has deleted meanwhile is skipped. The file is opened for
// writing because Windows cannot flush a read-only handle.
func syncCachedTorrents(paths []string) {
	dirs := make(map[string]struct{}, 1)
	for _, path := range paths {
		f, err := os.OpenFile(path, os.O_WRONLY, 0)
		if err != nil {
			continue
		}
		if hook := fileSyncHook.Load(); hook != nil {
			(*hook)(path)
		}
		_ = fsync.File(f)
		_ = f.Close()
		dirs[filepath.Dir(path)] = struct{}{}
	}
	for dir := range dirs {
		syncDir(dir)
	}
}

const (
	// restoreMaxAttempts bounds how many times a cached .torrent restore is
	// retried before falling back to the magnet URI / failing. Transient
	// filesystem errors (Spotlight, cloud-sync, a momentary open failure) are
	// the motivating case.
	restoreMaxAttempts = 3
	// restoreRetryBackoff is the base delay between restore attempts; the Nth
	// retry waits N*restoreRetryBackoff.
	restoreRetryBackoff = 100 * time.Millisecond
)

// restoreDisplayName derives a human-readable name for a persisted torrent that
// failed to restore, used only for surfacing the failure to the user. It is
// best-effort: cached .torrent name, then the magnet dn=, then a short hash.
func restoreDisplayName(entry PersistedTorrent, cachedPath string) string {
	if tor, _, err := loadTorrentFile(cachedPath, entry.InfoHashHex); err == nil && tor.Name != "" {
		return tor.Name
	}
	if entry.MagnetURI != "" {
		if mag, err := torrent.ParseMagnet(entry.MagnetURI); err == nil && mag.Name != "" {
			return mag.Name
		}
	}
	if len(entry.InfoHashHex) >= 12 {
		return entry.InfoHashHex[:12]
	}
	return entry.InfoHashHex
}

// unloadedDisplayName names an entry left unloaded because it crashed
// saintTorrent while being restored. Unlike restoreDisplayName it parses
// nothing, neither the cached .torrent nor the magnet URI, since that may be
// what crashed: it uses the name session.json kept, or a short hash.
func unloadedDisplayName(entry PersistedTorrent) string {
	const maxRunes = 80
	if name := entry.Name; name != "" {
		if utf8.RuneCountInString(name) <= maxRunes {
			return name
		}
		runes := []rune(name)
		return string(runes[:maxRunes-1]) + "…"
	}
	if len(entry.InfoHashHex) >= 12 {
		return entry.InfoHashHex[:12]
	}
	return entry.InfoHashHex
}

// unloadedNotice is the startup notice for the torrents left unloaded because
// they crashed saintTorrent while being restored. The TUI shows one line cut
// to its width, so the notice starts with the remedy and the names.
func unloadedNotice(names []string, crashDir string) string {
	quoted := make([]string, len(names))
	for i, name := range names {
		quoted[i] = strconv.Quote(name)
	}
	if len(names) == 1 {
		return fmt.Sprintf("Start with --start-paused to load %s, which crashed saintTorrent while loading and was not loaded "+
			"(crash details: %s)", quoted[0], crashDir)
	}
	return fmt.Sprintf("Start with --start-paused to load %d torrents that crashed saintTorrent while loading and were not loaded: %s "+
		"(crash details: %s)", len(names), strings.Join(quoted, ", "), crashDir)
}

// restoreFailure is a persisted torrent that was not restored, with the name
// shown for it and why.
type restoreFailure struct {
	entry PersistedTorrent
	name  string
	err   error
}

// sortRestoreFailures orders failures by name, then info-hash.
func sortRestoreFailures(failures []restoreFailure) {
	sort.Slice(failures, func(i, j int) bool {
		if failures[i].name != failures[j].name {
			return failures[i].name < failures[j].name
		}
		return failures[i].entry.InfoHashHex < failures[j].entry.InfoHashHex
	})
}

// appendRestoreFailureLog appends one line per failure to restore-failures.log
// in stateDir, so a failure can be diagnosed after the fact (the startup line
// is transient). Each line records the exact error, which is what reveals the
// root cause.
func appendRestoreFailureLog(stateDir string, failures []restoreFailure) {
	lf, err := os.OpenFile(filepath.Join(stateDir, "restore-failures.log"), os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0600)
	if err != nil {
		return
	}
	_ = lf.Chmod(0600) // a log an older version created 0644
	ts := time.Now().Format(time.RFC3339)
	for _, f := range failures {
		fmt.Fprintf(lf, "%s\tinfohash=%s\tdir=%s\tname=%q\terr=%v\n",
			ts, f.entry.InfoHashHex, f.entry.DownloadDir, f.name, f.err)
	}
	lf.Close()
}

// EnablePersistence initializes the manager state directory and restores previous torrents.
// It returns a non-fatal warning message (if any recovery was needed) and a fatal error.
//
// It also contains a crash of the previous run (see classifyPreviousRun): a
// torrent a crash was attributed to is restored paused and quarantined, or not
// loaded at all if it crashed while being restored, and after two unexplained
// crashes in a row every torrent is restored paused.
func (m *TorrentManager) EnablePersistence(stateDir string) (string, error) {
	// 1. Directory creation outside lock. The state is private to the user; a
	// torrents directory left 0755 by an older version is tightened, since the
	// cached files in it carry tracker passkeys.
	torrentsDir := filepath.Join(stateDir, "torrents")
	if err := os.MkdirAll(torrentsDir, 0700); err != nil {
		return "", fmt.Errorf("failed to create persistence directories: %w", err)
	}
	_ = os.Chmod(torrentsDir, 0700)
	// A crash between creating a temporary file and renaming it into place
	// leaves the temporary file behind.
	removeStaleTempFiles(stateDir, torrentsDir)

	// Work out what the last run left behind before this one marks itself as
	// running: the sentinel must be in place before restoring, which can crash
	// too. Without a crash directory nothing is recorded, but the sentinel
	// still counts unclean exits.
	crashDir := CrashDir(stateDir)
	var recorder *crashRecorder
	if err := os.MkdirAll(crashDir, 0700); err == nil {
		_ = os.Chmod(crashDir, 0700)
		recorder = &crashRecorder{dir: crashDir}
	}
	prevRun := classifyPreviousRun(stateDir, crashDir)
	m.mu.Lock()
	m.crash.Store(recorder)
	for _, sess := range m.sessions {
		sess.crash.Store(recorder)
	}
	startPaused := m.startPaused
	m.mu.Unlock()
	m.startRunningSentinel(stateDir)

	statePath := filepath.Join(stateDir, "session.json")
	var savedState PersistedState
	var warning string

	// 2. Read session.json outside lock
	data, err := os.ReadFile(statePath)
	if err == nil {
		corrupted := false
		if err := json.Unmarshal(data, &savedState); err != nil {
			corrupted = true
		} else if savedState.Version != 1 {
			corrupted = true
		}

		if corrupted {
			timestamp := time.Now().Format("20060102-150405")
			corruptPath := filepath.Join(stateDir, "session.json.corrupt_"+timestamp)
			if err := os.Rename(statePath, corruptPath); err != nil {
				warning = fmt.Sprintf("corrupted session.json detected but failed to rename: %v", err)
			} else {
				warning = fmt.Sprintf("corrupted session.json renamed to session.json.corrupt_%s", timestamp)
			}
			// Proceed with empty state
			savedState = PersistedState{}
		}
	} else if !os.IsNotExist(err) {
		return "", fmt.Errorf("failed to read session.json: %w", err)
	}

	// 3. Lock only to set restoring flag and stateDir
	m.mu.Lock()
	m.stateDir = stateDir
	m.restoring = true
	m.mu.Unlock()

	// 4. Load sessions outside manager lock (since AddMagnet/AddTorrentFile lock the manager)
	m.SetGlobalDownloadLimit(savedState.GlobalDownloadLimit)
	m.SetGlobalUploadLimit(savedState.GlobalUploadLimit)

	// Collect entries that fail to restore so the failure is surfaced to the
	// user instead of silently vanishing. The entry is still preserved in
	// session.json via failedTorrents and retried on the next launch.
	var restoreFailMu sync.Mutex
	var restoreFailures []restoreFailure
	// Quarantined entries, under restoreFailMu: those left unloaded, and how
	// many were loaded paused for a crash of the last run.
	var unloadedQuarantine []PersistedTorrent
	var crashPausedCount int

	restoreOne := func(entry PersistedTorrent) {
		// A crash while restoring entry is blamed on it, so the next start
		// leaves it unloaded instead of crashing again.
		defer m.crashGuard(crashComponentRestore, entry.InfoHashHex)()

		quarantined, note, component := entry.Quarantined, entry.CrashNote, entry.CrashComponent
		freshCrash := false
		if crash, ok := prevRun.crashes[strings.ToLower(entry.InfoHashHex)]; ok {
			quarantined, note, component, freshCrash = true, quarantineNote(crash), crash.component, true
		}
		if !quarantined {
			note, component = "", ""
		}
		if quarantined && component == crashComponentRestore && !startPaused {
			// Loading it would crash again while parsing it or building its
			// storage. Keep it, unloaded, until --start-paused loads it.
			kept := entry
			kept.Quarantined, kept.CrashNote, kept.CrashComponent = true, note, component
			m.mu.Lock()
			m.failedTorrents = append(m.failedTorrents, kept)
			m.mu.Unlock()
			restoreFailMu.Lock()
			unloadedQuarantine = append(unloadedQuarantine, kept)
			restoreFailMu.Unlock()
			return
		}
		pause := entry.Paused || quarantined || startPaused || prevRun.pauseAll

		absoluteDownloadDir, err := filepath.Abs(entry.DownloadDir)
		if err != nil {
			absoluteDownloadDir = entry.DownloadDir
		}

		var sess *Session
		var loadErr error
		cachedPath := filepath.Join(stateDir, "torrents", entry.InfoHashHex+".torrent")
		if _, statErr := os.Stat(cachedPath); statErr == nil {
			// Retry transient failures (e.g. a momentary file-open error from
			// the OS, Spotlight, or a cloud-sync touch) before giving up. Don't
			// retry deterministic errors: a permission denial (macOS TCC on
			// ~/Downloads etc.) or a corrupt torrent will never succeed on retry,
			// so retrying only wastes startup time.
			//
			// The cached copy is trusted only if it has the entry's info-hash:
			// restoring it under another one would bring back a different torrent.
			var cached *torrent.Torrent
			for attempt := 1; ; attempt++ {
				sess, cached, loadErr = m.addTorrentFile(cachedPath, absoluteDownloadDir, entry.InfoHashHex)
				if loadErr == nil || attempt >= restoreMaxAttempts || errors.Is(loadErr, os.ErrPermission) ||
					errors.Is(loadErr, errCachedTorrentMismatch) || errors.Is(loadErr, ErrPathInUse) || isTorrentParseError(loadErr) {
					break
				}
				time.Sleep(time.Duration(attempt) * restoreRetryBackoff)
			}
			if loadErr != nil && entry.MagnetURI != "" {
				// Fall back to the magnet URI, which also reaches the fallback
				// download directories. A torrent known to be private stays
				// private, rather than using DHT and PEX until its metadata
				// arrives again.
				private := entry.Private || (cached != nil && cached.Private)
				sess, loadErr = m.addMagnet(entry.MagnetURI, absoluteDownloadDir, private)
			}
		} else if entry.MagnetURI != "" {
			sess, loadErr = m.addMagnet(entry.MagnetURI, absoluteDownloadDir, entry.Private)
		} else {
			loadErr = fmt.Errorf("no cached torrent file or magnet URI available")
		}

		if sess != nil {
			if sess.IsMetadataMode() {
				sess.MergeFallbackDownloadDirs(entry.FallbackDownloadDirs)
			}

			// Restore AddedAt
			if entry.AddedAt != nil && !entry.AddedAt.IsZero() {
				sess.mu.Lock()
				sess.AddedAt = *entry.AddedAt
				sess.mu.Unlock()
			} else {
				// Fallback to cached torrent file modification time
				if stat, statErr := os.Stat(cachedPath); statErr == nil {
					sess.mu.Lock()
					sess.AddedAt = stat.ModTime()
					sess.mu.Unlock()
				}
			}

			// Re-apply properties to session
			sess.OnStateChange = func() {
				m.requestSaveState()
			}

			// Restore pause state
			if pause {
				sess.mu.Lock()
				sess.paused = true
				// Paused only because of how this run started: not persisted.
				sess.autoPaused = !entry.Paused && !quarantined
				if quarantined {
					// Loaded now, so only the quarantine is kept, not the
					// component that kept it unloaded.
					sess.setQuarantinedLocked(note)
				}
				var newEvents []string
				for _, ev := range sess.trackerEvents {
					if ev != "started" {
						newEvents = append(newEvents, ev)
					}
				}
				sess.trackerEvents = newEvents
				sess.mu.Unlock()
			}

			// Restore file priorities
			if len(entry.FilePriorities) > 0 {
				sess.mu.Lock()
				if sess.metadataMode {
					var pending []FilePriority
					for _, prio := range entry.FilePriorities {
						if prio >= PrioritySkip && prio <= PriorityHigh {
							pending = append(pending, prio)
						} else {
							pending = append(pending, PriorityNormal)
						}
					}
					sess.pendingFilePriorities = pending
				} else {
					sess.applyFilePrioritiesLocked(entry.FilePriorities)
				}
				sess.mu.Unlock()
			}
			// After the priorities, which the plan then drives.
			sess.restoreSequence(entry.Sequence)
			if quarantined && freshCrash {
				restoreFailMu.Lock()
				crashPausedCount++
				restoreFailMu.Unlock()
			}
		} else {
			// Restore failed, save the entry to failedTorrents so it is not lost,
			// with the pause and quarantine this start gave it.
			failed := entry
			failed.Paused = entry.Paused || quarantined
			failed.Quarantined, failed.CrashNote, failed.CrashComponent = quarantined, note, component
			m.mu.Lock()
			m.failedTorrents = append(m.failedTorrents, failed)
			m.mu.Unlock()

			restoreFailMu.Lock()
			restoreFailures = append(restoreFailures, restoreFailure{
				entry: entry,
				name:  restoreDisplayName(entry, cachedPath),
				err:   loadErr,
			})
			restoreFailMu.Unlock()
		}
	}

	// De-duplicate by info hash before restoring concurrently: the check-and-insert in
	// AddTorrentFile is not atomic, so two entries with the same hash could otherwise
	// build and insert two sessions and apply persisted properties to the detached one.
	uniqueEntries := make([]PersistedTorrent, 0, len(savedState.Torrents))
	seenHashes := make(map[string]bool, len(savedState.Torrents))
	for _, entry := range savedState.Torrents {
		key := strings.ToLower(entry.InfoHashHex)
		if key != "" {
			if seenHashes[key] {
				continue
			}
			seenHashes[key] = true
		}
		uniqueEntries = append(uniqueEntries, entry)
	}

	// Restore torrents concurrently (bounded by GOMAXPROCS). The heavy per-torrent work
	// — parsing the cached .torrent and opening storage — runs off the critical path;
	// manager mutations are mutex-protected and display order comes from a later sort,
	// so insertion order does not matter.
	workers := runtime.GOMAXPROCS(0)
	if workers > len(uniqueEntries) {
		workers = len(uniqueEntries)
	}
	if workers < 1 {
		workers = 1
	}
	entryCh := make(chan PersistedTorrent)
	var restoreWG sync.WaitGroup
	for w := 0; w < workers; w++ {
		restoreWG.Add(1)
		go func() {
			defer restoreWG.Done()
			for entry := range entryCh {
				restoreOne(entry)
			}
		}()
	}
	for _, entry := range uniqueEntries {
		entryCh <- entry
	}
	close(entryCh)
	restoreWG.Wait()

	if len(restoreFailures) > 0 {
		sortRestoreFailures(restoreFailures)

		// A saved .torrent this version cannot parse fails the same way on every
		// launch, so it is not reported as something a retry will fix.
		var retried, unparsable []string
		anyPermission := false
		for _, f := range restoreFailures {
			detail := f.name
			if f.err != nil {
				detail = fmt.Sprintf("%s (%v)", f.name, f.err)
				if errors.Is(f.err, os.ErrPermission) {
					anyPermission = true
				}
			}
			if isTorrentParseError(f.err) {
				unparsable = append(unparsable, detail)
			} else {
				retried = append(retried, detail)
			}
		}
		var failMsgs []string
		if len(retried) > 0 {
			failMsgs = append(failMsgs, fmt.Sprintf("%d torrent(s) failed to restore (kept and will retry next launch): %s",
				len(retried), strings.Join(retried, "; ")))
		}
		if len(unparsable) > 0 {
			failMsgs = append(failMsgs, fmt.Sprintf("%d torrent(s) failed to restore because this version cannot load the saved .torrent (kept; add the torrent again to replace it): %s",
				len(unparsable), strings.Join(unparsable, "; ")))
		}
		failMsg := strings.Join(failMsgs, "; ")
		if anyPermission {
			// macOS TCC: the launching app lacks access to the download folder.
			failMsg += ". Permission denied — grant your terminal app Full Disk Access " +
				"(System Settings > Privacy & Security), or use a download folder outside " +
				"~/Downloads, ~/Desktop and ~/Documents."
		}
		if warning != "" {
			warning = warning + "; " + failMsg
		} else {
			warning = failMsg
		}

		appendRestoreFailureLog(stateDir, restoreFailures)
	}

	// Crash containment comes first: the TUI shows one line, cut to its width.
	// A torrent that was not loaded at all leads, since only the notice shows
	// it and the remedy.
	var crashNotices []string
	if len(unloadedQuarantine) > 0 {
		unloaded := make([]restoreFailure, len(unloadedQuarantine))
		names := make([]string, len(unloadedQuarantine))
		for i, entry := range unloadedQuarantine {
			unloaded[i] = restoreFailure{
				entry: entry,
				name:  unloadedDisplayName(entry),
				err:   fmt.Errorf("not loaded, start with --start-paused to load it: %s", entry.CrashNote),
			}
		}
		sortRestoreFailures(unloaded)
		for i, f := range unloaded {
			names[i] = f.name
		}
		crashNotices = append(crashNotices, unloadedNotice(names, crashDir))
		appendRestoreFailureLog(stateDir, unloaded)
	}
	if prevRun.pauseAll {
		crashNotices = append(crashNotices, fmt.Sprintf(
			"saintTorrent stopped unexpectedly twice in a row; all torrents were restored paused for this run "+
				"(the next start restores them as they were). Crash details: %s", crashDir))
	}
	if crashPausedCount > 0 {
		crashNotices = append(crashNotices, fmt.Sprintf(
			"saintTorrent crashed while running %d torrent(s); they were restored paused (\"Paused after crash\"). Crash details: %s",
			crashPausedCount, crashDir))
	}
	if warning != "" {
		crashNotices = append(crashNotices, warning)
	}
	if notice := m.takeRestoreMigrationNotice(); notice != "" {
		crashNotices = append(crashNotices, notice)
	}
	warning = strings.Join(crashNotices, "; ")

	// 5. Turn off restoring and save initial state
	m.mu.Lock()
	m.restoring = false
	m.mu.Unlock()

	m.saveState()

	return warning, nil
}
