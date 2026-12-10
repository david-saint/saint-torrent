package downloader

import (
	"crypto/sha1"
	"encoding/binary"
	"net"
	"strconv"
	"sync"
	"testing"
	"time"

	"sainttorrent/pkg/peer"
	"sainttorrent/pkg/storage"
	"sainttorrent/pkg/torrent"
)

// TestSequenceNextBatchReachesConnectedSeed: a seed that connected while the
// batch was finished was told we were not interested, so it keeps us choked.
// Opening the next batch must tell it we are interested again, and the next
// episode must then download over that same connection.
func TestSequenceNextBatchReachesConnectedSeed(t *testing.T) {
	ep1 := []byte("episode one: thirty-two bytes!!!")
	ep2 := []byte("episode two: thirty-two bytes!!!")
	tor := &torrent.Torrent{
		Name:        "season",
		InfoHash:    sha1.Sum([]byte("sequence-swarm")),
		PieceLength: 32,
		PieceHashes: [][20]byte{sha1.Sum(ep1), sha1.Sum(ep2)},
		Files: []torrent.File{
			{Length: 32, Path: []string{"season", "E01.mkv"}},
			{Length: 32, Path: []string{"season", "E02.mkv"}},
		},
	}

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()

	var mu sync.Mutex
	var seen []peer.MessageID // Interested / NotInterested / Request, in order
	record := func(id peer.MessageID) {
		mu.Lock()
		seen = append(seen, id)
		mu.Unlock()
	}
	snapshot := func() []peer.MessageID {
		mu.Lock()
		defer mu.Unlock()
		return append([]peer.MessageID(nil), seen...)
	}

	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		hs, err := peer.ParseHandshake(conn)
		if err != nil {
			return
		}
		_, _ = conn.Write((&peer.Handshake{Pstr: "BitTorrent protocol", InfoHash: hs.InfoHash, PeerID: [20]byte{7}}).Serialize())
		_, _ = conn.Write((&peer.Message{ID: peer.MsgBitfield, Payload: []byte{0xC0}}).Serialize())
		for {
			msg, err := peer.ParseMessage(conn)
			if err != nil {
				return
			}
			if msg == nil {
				continue
			}
			switch msg.ID {
			case peer.MsgInterested:
				record(msg.ID)
				_, _ = conn.Write((&peer.Message{ID: peer.MsgUnchoke}).Serialize())
			case peer.MsgNotInterested:
				record(msg.ID)
			case peer.MsgRequest:
				record(msg.ID)
				index := binary.BigEndian.Uint32(msg.Payload[0:4])
				begin := binary.BigEndian.Uint32(msg.Payload[4:8])
				length := binary.BigEndian.Uint32(msg.Payload[8:12])
				data := ep1
				if index == 1 {
					data = ep2
				}
				payload := make([]byte, 8+length)
				binary.BigEndian.PutUint32(payload[0:4], index)
				binary.BigEndian.PutUint32(payload[4:8], begin)
				copy(payload[8:], data[begin:begin+length])
				_, _ = conn.Write((&peer.Message{ID: peer.MsgPiece, Payload: payload}).Serialize())
			}
		}
	}()

	dir := t.TempDir()
	st, err := storage.NewMemStorage(dir, []storage.FileInfo{
		{Path: "season/E01.mkv", Length: 32},
		{Path: "season/E02.mkv", Length: 32},
	}, 32)
	if err != nil {
		t.Fatal(err)
	}
	sess, err := NewSession(tor, st, [20]byte{1}, 0, dir)
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Close()

	plan := &SequencePlan{
		Episodes:        []SequenceEpisode{{File: 0, Label: "E01"}, {File: 1, Label: "E02"}},
		BatchSize:       1,
		PauseAfterBatch: true,
	}
	if err := sess.SetSequence(plan); err != nil {
		t.Fatal(err)
	}
	// Batch 1 (E01) is already on disk: the session wants nothing more.
	if err := st.WriteBlock(0, 0, ep1); err != nil {
		t.Fatal(err)
	}
	sess.markPieceCompleted(0)
	if !sess.IsCompleted() || !sess.Snapshot().Sequence.WindowDone {
		t.Fatal("batch 1 should be done before the seed connects")
	}

	sess.Start()
	_, portStr, _ := net.SplitHostPort(ln.Addr().String())
	port, _ := strconv.Atoi(portStr)
	sess.AddPeerFromDiscovery(net.JoinHostPort("127.0.0.1", strconv.Itoa(port)))

	waitFor := func(what string, cond func() bool) {
		t.Helper()
		deadline := time.Now().Add(10 * time.Second)
		for !cond() {
			if time.Now().After(deadline) {
				t.Fatalf("timed out waiting for %s; seed saw %v", what, snapshot())
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
	waitFor("not interested", func() bool {
		s := snapshot()
		return len(s) > 0 && s[0] == peer.MsgNotInterested
	})
	time.Sleep(200 * time.Millisecond)
	for _, id := range snapshot() {
		if id != peer.MsgNotInterested {
			t.Fatalf("seed saw %v before the next batch opened", snapshot())
		}
	}

	if !sess.SequenceNextBatch() {
		t.Fatal("next batch refused")
	}
	waitFor("episode 2", func() bool { return sess.IsCompleted() })

	got := make([]byte, 32)
	if _, err := st.ReadBlock(1, 0, got); err != nil {
		t.Fatal(err)
	}
	if string(got) != string(ep2) {
		t.Fatalf("episode 2 = %q", got)
	}
	if s := sess.Snapshot().Sequence; !s.Finished {
		t.Fatalf("plan not finished: %+v", s)
	}
}
