package downloader

import (
	"sync"
	"sync/atomic"

	"sainttorrent/pkg/storage"
)

const (
	// hotPieceCacheDefaultMaxBytes bounds total piece bytes retained in RAM
	// across all sessions for immediate re-seeding after completion.
	hotPieceCacheDefaultMaxBytes int64 = 64 << 20

	// hotPieceCacheMaxPieceBytes caps the size of a single cached piece so one
	// unusually large piece does not crowd out the rest of the cache.
	hotPieceCacheMaxPieceBytes int64 = 16 << 20

	// uploadDiskReadConcurrencyWhileDownloading caps concurrent cold disk reads
	// on the upload path while the session is still downloading, preventing
	// random 16 KiB seed reads from starving active piece writes on slow volumes.
	// Completed seeding sessions bypass this gate completely.
	uploadDiskReadConcurrencyWhileDownloading = 2
)

// hotPieceCacheLimit overrides hotPieceCacheDefaultMaxBytes when positive (tests).
var hotPieceCacheLimit atomic.Int64

// nextHotPieceSessionID assigns a unique non-zero key per Session so cached
// pieces never collide across sessions or across reopen of the same torrent.
var nextHotPieceSessionID atomic.Uint64

type hotPieceKey struct {
	sessionID  uint64
	pieceIndex int64
}

type hotPieceEntry struct {
	// Keep 64-bit atomic first so it stays 8-byte aligned on 32-bit platforms.
	lastUse atomic.Int64
	key     hotPieceKey
	data    []byte
	buf     *[]byte
	owner   *Session
}

type hotPieceEvicted struct {
	owner *Session
	buf   *[]byte
}

// hotPieceCache is a process-wide, byte-bounded cache of recently verified
// pieces. It lets uploadPump serve fresh pieces (announced via Have moments
// after completion) straight from RAM instead of issuing random 16 KiB pread
// syscalls against the download volume — which also keeps F_NOCACHE piece
// writes on macOS from punishing immediate re-seeding.
//
// Reads take only RLock and update lastUse atomically when the cache clock has
// moved, so concurrent upload goroutines never serialize against each other.
// Ownership of the pooled piece buffer passes into the cache on insert and is
// returned to owner.putPieceBuf once the entry is evicted or purged.
type hotPieceCache struct {
	// Keep 64-bit atomic first so it stays 8-byte aligned on 32-bit platforms.
	clock atomic.Int64
	mu    sync.RWMutex
	bytes int64
	items map[hotPieceKey]*hotPieceEntry
}

var hotPieces hotPieceCache

func hotPieceCacheMaxBytes() int64 {
	if override := hotPieceCacheLimit.Load(); override > 0 {
		return override
	}
	return hotPieceCacheDefaultMaxBytes
}

func (c *hotPieceCache) readBlock(sessionID uint64, pieceIndex, begin int64, dst []byte) bool {
	if sessionID == 0 || begin < 0 || len(dst) == 0 {
		return false
	}
	c.mu.RLock()
	if c.items == nil {
		c.mu.RUnlock()
		return false
	}
	entry := c.items[hotPieceKey{sessionID: sessionID, pieceIndex: pieceIndex}]
	if entry == nil {
		c.mu.RUnlock()
		return false
	}
	end := begin + int64(len(dst))
	if end < begin || end > int64(len(entry.data)) {
		c.mu.RUnlock()
		return false
	}
	copy(dst, entry.data[begin:end])
	if now := c.clock.Load(); entry.lastUse.Load() != now {
		entry.lastUse.Store(c.clock.Add(1))
	}
	c.mu.RUnlock()
	return true
}

// put hands ownership of buf (backing data) to the cache, reporting whether the
// cache kept it. A false return means the caller retains buf and must recycle it.
func (c *hotPieceCache) put(owner *Session, pieceIndex int64, data []byte, buf *[]byte) bool {
	if owner == nil || owner.hotCacheID == 0 || buf == nil || len(data) == 0 {
		return false
	}
	// In-memory storage is already in RAM; caching its pieces would only pin
	// extra assembly buffers in tests and benchmarks.
	if _, isMem := owner.Storage.(*storage.MemStorage); isMem {
		return false
	}
	size := int64(len(data))
	limit := hotPieceCacheMaxBytes()
	if size > hotPieceCacheMaxPieceBytes || size > limit {
		return false
	}

	key := hotPieceKey{sessionID: owner.hotCacheID, pieceIndex: pieceIndex}
	var evicted []hotPieceEvicted

	c.mu.Lock()
	if c.items == nil {
		c.items = make(map[hotPieceKey]*hotPieceEntry)
	}
	if existing, ok := c.items[key]; ok {
		c.bytes -= int64(len(existing.data))
		evicted = append(evicted, hotPieceEvicted{owner: existing.owner, buf: existing.buf})
		delete(c.items, key)
	}
	for c.bytes+size > limit && len(c.items) > 0 {
		var oldestKey hotPieceKey
		var oldest *hotPieceEntry
		var oldestStamp int64
		for k, e := range c.items {
			stamp := e.lastUse.Load()
			if oldest == nil || stamp < oldestStamp {
				oldestKey = k
				oldest = e
				oldestStamp = stamp
			}
		}
		if oldest == nil {
			break
		}
		delete(c.items, oldestKey)
		c.bytes -= int64(len(oldest.data))
		evicted = append(evicted, hotPieceEvicted{owner: oldest.owner, buf: oldest.buf})
	}
	stamp := c.clock.Add(1)
	entry := &hotPieceEntry{
		key:   key,
		data:  data,
		buf:   buf,
		owner: owner,
	}
	entry.lastUse.Store(stamp)
	c.items[key] = entry
	c.bytes += size
	c.mu.Unlock()

	for _, ev := range evicted {
		if ev.owner != nil && ev.buf != nil {
			ev.owner.putPieceBuf(ev.buf)
		}
	}
	return true
}

func (c *hotPieceCache) purgeSession(sessionID uint64) {
	if sessionID == 0 {
		return
	}
	var evicted []hotPieceEvicted

	c.mu.Lock()
	for k, e := range c.items {
		if k.sessionID == sessionID {
			delete(c.items, k)
			c.bytes -= int64(len(e.data))
			evicted = append(evicted, hotPieceEvicted{owner: e.owner, buf: e.buf})
		}
	}
	c.mu.Unlock()

	for _, ev := range evicted {
		if ev.owner != nil && ev.buf != nil {
			ev.owner.putPieceBuf(ev.buf)
		}
	}
}

// readUploadBlock fills buf for a peer's MsgRequest, checking the hot-piece RAM
// cache first and falling back to Storage.ReadBlock. While downloading, cold
// disk reads pass through uploadDiskReadGate so random seed reads cannot flood
// a slow download volume; completed seeding torrents run ungated.
func (s *Session) readUploadBlock(index, begin int64, buf []byte, downloading bool) error {
	if hotPieces.readBlock(s.hotCacheID, index, begin, buf) {
		return nil
	}
	if downloading && s.uploadDiskReadGate != nil {
		if s.ctx != nil {
			select {
			case s.uploadDiskReadGate <- struct{}{}:
				defer func() { <-s.uploadDiskReadGate }()
			case <-s.ctx.Done():
				return s.ctx.Err()
			}
		} else {
			s.uploadDiskReadGate <- struct{}{}
			defer func() { <-s.uploadDiskReadGate }()
		}
	}
	_, err := s.Storage.ReadBlock(index, begin, buf)
	return err
}
