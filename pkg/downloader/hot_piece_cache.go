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
	referenced atomic.Bool
	key        hotPieceKey
	data       []byte
	buf        *[]byte
	owner      *Session
	prev       *hotPieceEntry
	next       *hotPieceEntry
}

type hotPieceEvicted struct {
	owner *Session
	buf   *[]byte
}

// hotPieceCache is a process-wide, byte-bounded cache of recently verified
// pieces. It lets uploadPump serve fresh pieces (announced via Have moments
// after completion) straight from RAM instead of issuing random 16 KiB pread
// syscalls against the download volume — which also keeps F_NOCACHE piece
// writes on macOS external volumes from punishing immediate re-seeding.
//
// Reads take only RLock and mark entry.referenced atomically (without taking
// the write lock). Writes maintain an intrusive circular doubly-linked CLOCK
// ring so eviction runs in O(1) amortized time with zero map scans. Ownership
// of the pooled piece buffer passes into the cache on insert and is returned to
// owner.putPieceBuf once the entry is evicted or purged.
type hotPieceCache struct {
	mu    sync.RWMutex
	bytes int64
	items map[hotPieceKey]*hotPieceEntry
	hand  *hotPieceEntry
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
	if !entry.referenced.Load() {
		entry.referenced.Store(true)
	}
	c.mu.RUnlock()
	return true
}

// linkBeforeHandLocked inserts e immediately behind c.hand so new entries wait
// a full pass of the CLOCK hand before becoming eviction candidates.
// Caller holds c.mu exclusively.
func (c *hotPieceCache) linkBeforeHandLocked(e *hotPieceEntry) {
	if c.hand == nil {
		e.prev = e
		e.next = e
		c.hand = e
		return
	}
	tail := c.hand.prev
	e.prev = tail
	e.next = c.hand
	tail.next = e
	c.hand.prev = e
}

// unlinkLocked removes e from the CLOCK ring and advances c.hand if e was the
// hand entry. Caller holds c.mu exclusively.
func (c *hotPieceCache) unlinkLocked(e *hotPieceEntry) {
	if e.next == e {
		c.hand = nil
	} else {
		e.prev.next = e.next
		e.next.prev = e.prev
		if c.hand == e {
			c.hand = e.next
		}
	}
	e.prev = nil
	e.next = nil
}

// evictOneLocked advances the CLOCK hand until it finds an unreferenced entry
// and unlinks it in O(1) amortized time. Caller holds c.mu exclusively.
func (c *hotPieceCache) evictOneLocked() *hotPieceEntry {
	for c.hand != nil {
		cand := c.hand
		if cand.referenced.Swap(false) {
			c.hand = cand.next
			continue
		}
		c.unlinkLocked(cand)
		delete(c.items, cand.key)
		c.bytes -= int64(len(cand.data))
		return cand
	}
	return nil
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
		c.unlinkLocked(existing)
		delete(c.items, key)
		c.bytes -= int64(len(existing.data))
		evicted = append(evicted, hotPieceEvicted{owner: existing.owner, buf: existing.buf})
	}
	for c.bytes+size > limit && c.hand != nil {
		cand := c.evictOneLocked()
		if cand == nil {
			break
		}
		evicted = append(evicted, hotPieceEvicted{owner: cand.owner, buf: cand.buf})
	}
	entry := &hotPieceEntry{
		key:   key,
		data:  data,
		buf:   buf,
		owner: owner,
	}
	c.linkBeforeHandLocked(entry)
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
			c.unlinkLocked(e)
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
// cache first and falling back directly to Storage.ReadBlock without ever
// blocking the peer loop on a shared semaphore.
func (s *Session) readUploadBlock(index, begin int64, buf []byte) error {
	if hotPieces.readBlock(s.hotCacheID, index, begin, buf) {
		return nil
	}
	_, err := s.Storage.ReadBlock(index, begin, buf)
	return err
}
