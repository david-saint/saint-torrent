package downloader

import (
	"bytes"
	"crypto/sha1"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"sainttorrent/pkg/storage"
	"sainttorrent/pkg/torrent"
)

type countingReadStorage struct {
	storage.Storage
	reads atomic.Int64
}

func (c *countingReadStorage) ReadBlock(pieceIndex, offset int64, buf []byte) (int, error) {
	c.reads.Add(1)
	return c.Storage.ReadBlock(pieceIndex, offset, buf)
}

func newDiskBackedTestSession(t *testing.T, pieceLen int64, numPieces int) (*Session, *countingReadStorage, [][]byte) {
	t.Helper()
	pieces := make([][]byte, numPieces)
	hashes := make([][20]byte, numPieces)
	for i := range numPieces {
		p := make([]byte, pieceLen)
		for j := range p {
			p[j] = byte((i*37 + j*13) & 0xff)
		}
		pieces[i] = p
		hashes[i] = sha1.Sum(p)
	}
	totalLen := pieceLen * int64(numPieces)
	base, err := storage.NewFileStorage(t.TempDir(), []storage.FileInfo{{Path: "data.bin", Length: totalLen}}, pieceLen)
	if err != nil {
		t.Fatal(err)
	}
	wrapped := &countingReadStorage{Storage: base}
	tor := &torrent.Torrent{
		Name:        "data.bin",
		InfoHash:    sha1.Sum([]byte(t.Name())),
		PieceLength: pieceLen,
		PieceHashes: hashes,
		Files:       []torrent.File{{Path: []string{"data.bin"}, Length: totalLen}},
	}
	sess, err := NewSession(tor, wrapped, [20]byte{}, 0, base.BaseDir())
	if err != nil {
		_ = base.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() { sess.Close() })
	return sess, wrapped, pieces
}

func TestHotPieceCacheServesUploadWithoutDiskRead(t *testing.T) {
	const pieceLen = 32 * 1024
	sess, st, pieces := newDiskBackedTestSession(t, pieceLen, 4)

	buf := sess.getPieceBuf(pieceLen)
	copy(*buf, pieces[0])
	sess.processCompletedPiece(pieceWriteJob{
		index:    0,
		hash:     sha1.Sum(pieces[0]),
		data:     *buf,
		pieceBuf: buf,
	})

	got := make([]byte, BlockSize)
	if err := sess.readUploadBlock(0, 0, got); err != nil {
		t.Fatalf("readUploadBlock: %v", err)
	}
	if !bytes.Equal(got, pieces[0][:BlockSize]) {
		t.Fatal("readUploadBlock returned wrong bytes from hot cache")
	}
	if reads := st.reads.Load(); reads != 0 {
		t.Fatalf("Storage.ReadBlock called %d times on hot piece; want 0", reads)
	}

	// Closing the session purges its cached entries.
	sess.Close()
	if hotPieces.readBlock(sess.hotCacheID, 0, 0, got) {
		t.Fatal("hot piece survived Session.Close()")
	}
}

func TestHotPieceCacheClockEvictsUnreferencedAtBudget(t *testing.T) {
	const pieceLen = 16 * 1024
	prevLimit := hotPieceCacheLimit.Swap(2 * pieceLen)
	t.Cleanup(func() { hotPieceCacheLimit.Store(prevLimit) })

	sess, st, pieces := newDiskBackedTestSession(t, pieceLen, 4)

	// Insert piece 0 and piece 1 (fills 2-piece budget).
	for _, idx := range []int{0, 1} {
		bp := sess.getPieceBuf(pieceLen)
		copy(*bp, pieces[idx])
		sess.processCompletedPiece(pieceWriteJob{
			index:    int64(idx),
			hash:     sha1.Sum(pieces[idx]),
			data:     *bp,
			pieceBuf: bp,
		})
	}

	// Reading piece 0 sets its CLOCK reference bit, giving it a second chance
	// ahead of unreferenced piece 1.
	got := make([]byte, BlockSize)
	if err := sess.readUploadBlock(0, 0, got); err != nil {
		t.Fatal(err)
	}

	// Insert piece 2: CLOCK clears piece 0's reference bit and evicts piece 1.
	bp := sess.getPieceBuf(pieceLen)
	copy(*bp, pieces[2])
	sess.processCompletedPiece(pieceWriteJob{
		index:    2,
		hash:     sha1.Sum(pieces[2]),
		data:     *bp,
		pieceBuf: bp,
	})

	if !hotPieces.readBlock(sess.hotCacheID, 0, 0, got) {
		t.Fatal("recently read piece 0 was unexpectedly evicted")
	}
	if !hotPieces.readBlock(sess.hotCacheID, 2, 0, got) {
		t.Fatal("newly inserted piece 2 was not cached")
	}
	if hotPieces.readBlock(sess.hotCacheID, 1, 0, got) {
		t.Fatal("unreferenced piece 1 should have been evicted")
	}

	// Evicted piece 1 falls back cleanly to Storage.ReadBlock.
	if err := sess.readUploadBlock(1, 0, got); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, pieces[1]) {
		t.Fatal("fallback ReadBlock returned wrong data")
	}
	if st.reads.Load() != 1 {
		t.Fatalf("Storage.ReadBlock calls = %d; want 1", st.reads.Load())
	}

	// Re-inserting an existing key updates cleanly without corrupting the ring.
	bp2 := sess.getPieceBuf(pieceLen)
	copy(*bp2, pieces[2])
	if !hotPieces.put(sess, 2, *bp2, bp2) {
		t.Fatal("re-inserting piece 2 failed")
	}
	bp3 := sess.getPieceBuf(pieceLen)
	copy(*bp3, pieces[3])
	if !hotPieces.put(sess, 3, *bp3, bp3) {
		t.Fatal("inserting piece 3 failed")
	}
	if !hotPieces.readBlock(sess.hotCacheID, 3, 0, got) || !bytes.Equal(got, pieces[3]) {
		t.Fatal("piece 3 not readable after CLOCK eviction")
	}
}

func TestHotPieceCacheConcurrentReadsAndEvictions(t *testing.T) {
	const pieceLen = 16 * 1024
	prevLimit := hotPieceCacheLimit.Swap(4 * pieceLen)
	t.Cleanup(func() { hotPieceCacheLimit.Store(prevLimit) })

	sess, _, pieces := newDiskBackedTestSession(t, pieceLen, 12)
	var wg sync.WaitGroup
	for w := range 4 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			buf := make([]byte, BlockSize)
			for i := range 24 {
				idx := (id*3 + i) % len(pieces)
				if i%3 == 0 {
					bp := sess.getPieceBuf(pieceLen)
					copy(*bp, pieces[idx])
					if !hotPieces.put(sess, int64(idx), *bp, bp) {
						sess.putPieceBuf(bp)
					}
				} else if hotPieces.readBlock(sess.hotCacheID, int64(idx), 0, buf) {
					if !bytes.Equal(buf, pieces[idx]) {
						t.Errorf("corrupted bytes for piece %d", idx)
					}
				}
			}
		}(w)
	}
	wg.Wait()
}

func TestHotPieceCachePurgedOnStorageRepair(t *testing.T) {
	const pieceLen = 16 * 1024
	sess, _, pieces := newDiskBackedTestSession(t, pieceLen, 2)

	bp := sess.getPieceBuf(pieceLen)
	copy(*bp, pieces[0])
	sess.processCompletedPiece(pieceWriteJob{
		index:    0,
		hash:     sha1.Sum(pieces[0]),
		data:     *bp,
		pieceBuf: bp,
	})
	buf := make([]byte, BlockSize)
	if !hotPieces.readBlock(sess.hotCacheID, 0, 0, buf) {
		t.Fatal("piece 0 was not cached")
	}

	sess.resetProgressAfterStorageRepair(1)
	if hotPieces.readBlock(sess.hotCacheID, 0, 0, buf) {
		t.Fatal("hot cache was not purged after storage repair")
	}
}

func TestShouldFlushOnTickThrottlesActiveHintsOnly(t *testing.T) {
	sess, _, _ := newDiskBackedTestSession(t, 16*1024, 2)

	prev := stateHintPersistInterval
	stateHintPersistInterval = 5 * time.Second
	t.Cleanup(func() { stateHintPersistInterval = prev })

	// Clean session does not flush.
	if sess.shouldFlushOnTick(time.Time{}) {
		t.Fatal("clean session should not flush")
	}

	sess.mu.Lock()
	sess.stateDirty = true
	sess.mu.Unlock()

	// First tick flushes immediately.
	if !sess.shouldFlushOnTick(time.Time{}) {
		t.Fatal("first dirty tick should flush")
	}
	// Recent active hint is throttled.
	if sess.shouldFlushOnTick(time.Now().Add(-time.Second)) {
		t.Fatal("active download hint should be throttled inside stateHintPersistInterval")
	}
	// Expired active hint flushes.
	if !sess.shouldFlushOnTick(time.Now().Add(-6 * time.Second)) {
		t.Fatal("active download hint should flush after stateHintPersistInterval")
	}
	// Quiescent (paused, post-verification) durable checkpoint flushes on every
	// tick without waiting.
	sess.mu.Lock()
	sess.verifying = false
	sess.paused = true
	sess.mu.Unlock()
	if !sess.shouldFlushOnTick(time.Now()) {
		t.Fatal("quiescent durable checkpoint should not be throttled")
	}
}
