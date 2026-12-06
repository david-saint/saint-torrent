package storage

import (
	"bytes"
	"crypto/sha1"
	"reflect"
	"sync"
	"testing"
)

func TestWriteNoCacheStaysBufferedOnInternalVolume(t *testing.T) {
	if !writeNoCacheSupported {
		t.Skip("F_NOCACHE write path is Darwin-only")
	}

	// t.TempDir() lives on the internal boot volume (volumeGuard == nil), so
	// even large files/pieces stay buffered to preserve fast NVMe throughput.
	const pieceLen = 1 << 20
	const fileLen = 2 << 20
	st, err := NewFileStorage(t.TempDir(), []FileInfo{{Path: "internal.bin", Length: fileLen}}, pieceLen)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	if st.files[0].volumeGuard != nil {
		t.Skip("t.TempDir() resolved onto an external /Volumes mount")
	}
	if st.files[0].preferWriteNoCache {
		t.Fatal("internal volume file should not enable F_NOCACHE")
	}
	p0 := bytes.Repeat([]byte{0x44}, pieceLen)
	if err := st.WriteBlock(0, 0, p0); err != nil {
		t.Fatal(err)
	}
	w := st.files[0].writeHandle.Load()
	if w == nil || w.noCache {
		t.Fatalf("internal volume cached writer = %+v; want noCache=false", w)
	}
}

func TestWriteNoCacheThresholdSelection(t *testing.T) {
	if !writeNoCacheSupported {
		t.Skip("F_NOCACHE write path is Darwin-only")
	}

	prevAll := writeNoCacheAllVolumes
	writeNoCacheAllVolumes = true
	t.Cleanup(func() { writeNoCacheAllVolumes = prevAll })

	// Real 2 MiB file with 1 MiB pieces: qualifies for F_NOCACHE on external volumes.
	const pieceLen = 1 << 20
	const fileLen = 2 << 20
	dir := t.TempDir()
	st, err := NewFileStorage(dir, []FileInfo{
		{Path: "big.bin", Length: fileLen},
		{Path: "small.nfo", Length: 512},
	}, pieceLen)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	helper := newGatedSpawner(t)
	st.spawner = helper.spawn

	if !st.files[0].preferWriteNoCache {
		t.Fatal("big.bin should prefer F_NOCACHE")
	}
	if st.files[1].preferWriteNoCache {
		t.Fatal("small.nfo should stay buffered")
	}

	// Write piece 0 (entirely in big.bin) and piece 1 (big.bin) + piece 2 (tail in small.nfo).
	p0 := bytes.Repeat([]byte{0x11}, pieceLen)
	p1 := bytes.Repeat([]byte{0x22}, pieceLen)
	p2 := bytes.Repeat([]byte{0x33}, 512)
	if err := st.WriteBlock(0, 0, p0); err != nil {
		t.Fatal(err)
	}
	if err := st.WriteBlock(1, 0, p1); err != nil {
		t.Fatal(err)
	}

	w0 := st.files[0].writeHandle.Load()
	if w0 == nil || !w0.noCache {
		t.Fatalf("big.bin cached writer = %+v; want noCache=true", w0)
	}

	// WriteBehind must not spawn a flush helper when only F_NOCACHE files were written.
	st.WriteBehind()
	if spawns := helper.spawns.Load(); spawns != 0 {
		t.Fatalf("WriteBehind spawned %d helpers for F_NOCACHE-only writes; want 0", spawns)
	}

	// Reading big.bin must open a separate cached readHandle instead of sharing
	// the F_NOCACHE writeHandle.
	buf := make([]byte, 4096)
	if _, err := st.ReadBlock(0, 123, buf); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(buf, p0[123:123+len(buf)]) {
		t.Fatal("ReadBlock returned unexpected bytes for F_NOCACHE file")
	}
	if !hasReadHandle(st.files[0]) {
		t.Fatal("big.bin reused F_NOCACHE writeHandle for reads; want separate cached readHandle")
	}

	// Writing small.nfo uses buffered I/O and still triggers WriteBehind.
	if err := st.WriteBlock(2, 0, p2); err != nil {
		t.Fatal(err)
	}
	w1 := st.files[1].writeHandle.Load()
	if w1 == nil || w1.noCache {
		t.Fatalf("small.nfo cached writer = %+v; want noCache=false", w1)
	}
	st.WriteBehind()
	if spawns, files := helper.spawns.Load(), helper.files.Load(); spawns != 1 || files != 1 {
		t.Fatalf("WriteBehind spawns=%d files=%d; want 1 spawn covering only small.nfo", spawns, files)
	}
	helper.release()

	// Verify all pieces and confirm durable checkpoint still trusts F_NOCACHE files.
	for idx, want := range [][]byte{p0, p1, p2} {
		ok, err := st.VerifyPiece(int64(idx), sha1.Sum(want))
		if err != nil || !ok {
			t.Fatalf("VerifyPiece(%d) = (%v, %v); want (true, nil)", idx, ok, err)
		}
	}
	const hash = "0123456789abcdef0123456789abcdef01234567"
	if err := st.SaveResumeState(hash, []int{0, 1, 2}, nil, true); err != nil {
		t.Fatalf("SaveResumeState durable: %v", err)
	}
	got, err := st.LoadResumeState(hash)
	if err != nil {
		t.Fatalf("LoadResumeState: %v", err)
	}
	if want := (ResumeState{Verified: []int{0, 1, 2}}); !reflect.DeepEqual(got, want) {
		t.Fatalf("LoadResumeState = %+v; want %+v", got, want)
	}
}

func TestWriteNoCacheConcurrentWrites(t *testing.T) {
	if !writeNoCacheSupported {
		t.Skip("F_NOCACHE write path is Darwin-only")
	}

	prevPiece, prevFile, prevAll := writeNoCacheMinPieceLen, writeNoCacheMinFileLen, writeNoCacheAllVolumes
	writeNoCacheMinPieceLen = 4096
	writeNoCacheMinFileLen = 4096
	writeNoCacheAllVolumes = true
	t.Cleanup(func() {
		writeNoCacheMinPieceLen = prevPiece
		writeNoCacheMinFileLen = prevFile
		writeNoCacheAllVolumes = prevAll
	})

	const pieceLen = 4096
	const numPieces = 16
	st, err := NewFileStorage(t.TempDir(), []FileInfo{{Path: "concurrent.bin", Length: pieceLen * numPieces}}, pieceLen)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	pieces := make([][]byte, numPieces)
	for i := range pieces {
		pieces[i] = budgetPiece(i, pieceLen)
	}

	var wg sync.WaitGroup
	for i := range numPieces {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			if err := st.WriteBlock(int64(idx), 0, pieces[idx]); err != nil {
				t.Errorf("WriteBlock(%d): %v", idx, err)
			}
		}(i)
	}
	wg.Wait()

	for i, want := range pieces {
		ok, err := st.VerifyPiece(int64(i), sha1.Sum(want))
		if err != nil || !ok {
			t.Fatalf("VerifyPiece(%d) = (%v, %v); want (true, nil)", i, ok, err)
		}
	}
}
