package downloader

import (
	"bytes"
	"crypto/sha1"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"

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
	if err := sess.readUploadBlock(0, 0, got, true); err != nil {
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

func TestHotPieceCacheEvictsOldestAtBudget(t *testing.T) {
	const pieceLen = 16 * 1024
	prevLimit := hotPieceCacheLimit.Swap(2 * pieceLen)
	t.Cleanup(func() { hotPieceCacheLimit.Store(prevLimit) })

	sess, st, pieces := newDiskBackedTestSession(t, pieceLen, 3)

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

	// Touch piece 0 so its lastUse advances ahead of piece 1.
	got := make([]byte, BlockSize)
	if err := sess.readUploadBlock(0, 0, got, true); err != nil {
		t.Fatal(err)
	}

	// Insert piece 2: must evict piece 1, keeping piece 0 and piece 2.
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
		t.Fatal("oldest piece 1 should have been evicted")
	}

	// Evicted piece 1 falls back cleanly to Storage.ReadBlock.
	if err := sess.readUploadBlock(1, 0, got, true); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, pieces[1]) {
		t.Fatal("fallback ReadBlock returned wrong data")
	}
	if st.reads.Load() != 1 {
		t.Fatalf("Storage.ReadBlock calls = %d; want 1", st.reads.Load())
	}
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

type blockingReadStorage struct {
	storage.Storage
	inFlight    atomic.Int32
	maxInFlight atomic.Int32
	entered     chan struct{}
	release     chan struct{}
}

func (b *blockingReadStorage) ReadBlock(pieceIndex, offset int64, buf []byte) (int, error) {
	cur := b.inFlight.Add(1)
	for {
		prev := b.maxInFlight.Load()
		if cur <= prev || b.maxInFlight.CompareAndSwap(prev, cur) {
			break
		}
	}
	b.entered <- struct{}{}
	<-b.release
	b.inFlight.Add(-1)
	return b.Storage.ReadBlock(pieceIndex, offset, buf)
}

func TestUploadReadGateBoundsColdReadsWhileDownloading(t *testing.T) {
	const pieceLen = 16 * 1024
	base, err := storage.NewFileStorage(t.TempDir(), []storage.FileInfo{{Path: "data.bin", Length: pieceLen}}, pieceLen)
	if err != nil {
		t.Fatal(err)
	}
	data := bytes.Repeat([]byte{0x5a}, pieceLen)
	if err := base.WriteBlock(0, 0, data); err != nil {
		t.Fatal(err)
	}
	blocker := &blockingReadStorage{
		Storage: base,
		entered: make(chan struct{}, 8),
		release: make(chan struct{}),
	}
	tor := &torrent.Torrent{
		Name:        "data.bin",
		InfoHash:    sha1.Sum([]byte(t.Name())),
		PieceLength: pieceLen,
		PieceHashes: [][20]byte{sha1.Sum(data)},
		Files:       []torrent.File{{Path: []string{"data.bin"}, Length: pieceLen}},
	}
	sess, err := NewSession(tor, blocker, [20]byte{}, 0, base.BaseDir())
	if err != nil {
		_ = base.Close()
		t.Fatal(err)
	}
	defer sess.Close()

	// While downloading, only uploadDiskReadConcurrencyWhileDownloading cold
	// reads may enter Storage.ReadBlock concurrently.
	const callers = 5
	var wg sync.WaitGroup
	for range callers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			buf := make([]byte, BlockSize)
			if err := sess.readUploadBlock(0, 0, buf, true); err != nil {
				t.Errorf("readUploadBlock: %v", err)
			}
		}()
	}

	for range uploadDiskReadConcurrencyWhileDownloading {
		select {
		case <-blocker.entered:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for gated readers to enter ReadBlock")
		}
	}
	select {
	case <-blocker.entered:
		t.Fatal("more cold readers entered ReadBlock than uploadDiskReadConcurrencyWhileDownloading")
	case <-time.After(30 * time.Millisecond):
	}
	close(blocker.release)
	wg.Wait()

	if got := blocker.maxInFlight.Load(); got != uploadDiskReadConcurrencyWhileDownloading {
		t.Fatalf("max concurrent cold reads while downloading = %d; want %d", got, uploadDiskReadConcurrencyWhileDownloading)
	}

	// Once completed (downloading=false), all callers enter ReadBlock ungated.
	blocker.maxInFlight.Store(0)
	blocker.entered = make(chan struct{}, callers)
	blocker.release = make(chan struct{})
	for range callers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			buf := make([]byte, BlockSize)
			if err := sess.readUploadBlock(0, 0, buf, false); err != nil {
				t.Errorf("readUploadBlock seeding: %v", err)
			}
		}()
	}
	for range callers {
		select {
		case <-blocker.entered:
		case <-time.After(2 * time.Second):
			t.Fatal("seeding readers should not be gated")
		}
	}
	close(blocker.release)
	wg.Wait()
	if got := blocker.maxInFlight.Load(); got != callers {
		t.Fatalf("max concurrent reads while seeding = %d; want %d", got, callers)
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

func TestHotPieceCacheAtomicsAreAligned(t *testing.T) {
	c := &hotPieceCache{}
	if addr := uintptr(unsafe.Pointer(&c.clock)); addr%8 != 0 {
		t.Fatalf("hotPieceCache.clock is not 64-bit aligned: %#x", addr)
	}
	e := &hotPieceEntry{}
	if addr := uintptr(unsafe.Pointer(&e.lastUse)); addr%8 != 0 {
		t.Fatalf("hotPieceEntry.lastUse is not 64-bit aligned: %#x", addr)
	}
}
