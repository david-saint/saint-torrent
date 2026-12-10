package main

import (
	"crypto/sha1"
	"fmt"
	"strings"
	"testing"

	tea "github.com/charmbracelet/bubbletea"
	"github.com/charmbracelet/x/ansi"
	"sainttorrent/pkg/downloader"
	"sainttorrent/pkg/storage"
	"sainttorrent/pkg/torrent"
)

// seasonFiles lists n episodes with a subtitle each and a sample. Episodes
// listed in empty are zero-length, which a plan counts as downloaded.
func seasonFiles(n int, empty map[int]bool) []torrent.File {
	var files []torrent.File
	for i := 1; i <= n; i++ {
		length := int64(64)
		if empty[i] {
			length = 0
		}
		files = append(files, torrent.File{Length: length, Path: []string{"Show.S01", fmt.Sprintf("Show.S01E%02d.1080p.mkv", i)}})
	}
	files = append(files,
		torrent.File{Length: 4, Path: []string{"Show.S01", "Show.S01E01.1080p.en.srt"}},
		torrent.File{Length: 8, Path: []string{"Show.S01", "Sample", "sample.mkv"}},
	)
	return files
}

// newSeasonSession adds a torrent with files to a fresh manager.
func newSeasonSession(t *testing.T, files []torrent.File) (*downloader.TorrentManager, *downloader.Session, string) {
	t.Helper()
	var total int64
	var infos []storage.FileInfo
	for _, f := range files {
		total += f.Length
		infos = append(infos, storage.FileInfo{Path: strings.Join(f.Path, "/"), Length: f.Length})
	}
	const pieceLen = 32
	tor := &torrent.Torrent{
		InfoHash:    sha1.Sum([]byte(fmt.Sprintf("season-%d-%d", len(files), total))),
		Name:        "Show.S01",
		PieceLength: pieceLen,
		PieceHashes: make([][20]byte, (total+pieceLen-1)/pieceLen),
		Files:       files,
	}
	st, err := storage.NewMemStorage(t.TempDir(), infos, pieceLen)
	if err != nil {
		t.Fatal(err)
	}
	sess, err := downloader.NewSession(tor, st, [20]byte{}, 6881, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	mgr := downloader.NewTorrentManager()
	t.Cleanup(mgr.Close)
	hash := fmt.Sprintf("%x", tor.InfoHash)
	mgr.AddSession(hash, sess)
	return mgr, sess, hash
}

func sized(t *testing.T, m model, w, h int) model {
	t.Helper()
	updated, _ := m.Update(tea.WindowSizeMsg{Width: w, Height: h})
	return updated.(model)
}

func runes(s string) tea.KeyMsg { return tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune(s)} }

// TestEpisodePlanRendersInEveryTheme draws a sequenced torrent's list row and
// details in every theme and width: the plan's state must show, no line may
// overrun the terminal, and the plan's keys must be listed.
func TestEpisodePlanRendersInEveryTheme(t *testing.T) {
	cases := []struct {
		name       string
		empty      map[int]bool
		batch      int
		wantList   string
		wantDetail []string
		wantKeys   []string
	}{
		{"running", map[int]bool{1: true}, 3, "E02 of 6", []string{"SEQUENCE", "E02", "✓ ready", "pause here"}, []string{"Next batch", "Play E01", "Edit plan"}},
		{"batch done", map[int]bool{1: true, 2: true}, 2, "Batch 1 done", []string{"SEQUENCE", "waiting for you", "held"}, []string{"Next batch", "Keep going"}},
	}
	for _, c := range cases {
		mgr, sess, _ := newSeasonSession(t, seasonFiles(6, c.empty))
		plan, ok := downloader.DetectEpisodes(sess.Files())
		if !ok {
			t.Fatal("season not detected")
		}
		plan.BatchSize = c.batch
		if err := sess.SetSequence(plan); err != nil {
			t.Fatal(err)
		}
		for _, th := range themes {
			for _, w := range []int{40, 80, 140} {
				m := initialModel(mgr, ".", "", nil)
				m.theme = th
				m = sized(t, m, w, 60)
				list := ansi.Strip(m.View())
				assertFits(t, list, w, th.name, c.name, "list")
				if w >= 80 && !strings.Contains(list, c.wantList) {
					t.Errorf("%s/%s/%d list lacks %q:\n%s", th.name, c.name, w, c.wantList, list)
				}
				m = pressKey(t, m, tea.KeyMsg{Type: tea.KeyEnter})
				if m.viewMode != viewDetail {
					t.Fatalf("enter did not open details")
				}
				detail := ansi.Strip(m.View())
				assertFits(t, detail, w, th.name, c.name, "details")
				if w < 80 {
					continue
				}
				full := ansi.Strip(m.detailViewBody())
				for _, want := range append(append([]string(nil), c.wantDetail...), c.wantKeys...) {
					if !strings.Contains(full, want) {
						t.Errorf("%s/%s/%d details lack %q:\n%s", th.name, c.name, w, want, full)
					}
				}
				// Nothing wraps: the title keeps its summary and the pause
				// line its hint on the same line.
				if w == 140 {
					for _, pair := range [][2]string{{"SEQUENCE", "per batch"}, {"‖", "n starts"}} {
						if !lineWith(full, pair[0], pair[1]) {
							t.Errorf("%s/%s: no line holds both %q and %q:\n%s", th.name, c.name, pair[0], pair[1], full)
						}
					}
				}
			}
		}
	}
}

func lineWith(view, a, b string) bool {
	for _, line := range strings.Split(view, "\n") {
		if strings.Contains(line, a) && strings.Contains(line, b) {
			return true
		}
	}
	return false
}

func assertFits(t *testing.T, view string, w int, parts ...string) {
	t.Helper()
	for _, line := range strings.Split(view, "\n") {
		if got := ansi.StringWidth(line); got > w {
			t.Errorf("%v: line of width %d > %d: %q", parts, got, w, line)
			return
		}
	}
}

func TestEpisodeKeysDriveThePlan(t *testing.T) {
	mgr, sess, _ := newSeasonSession(t, seasonFiles(4, map[int]bool{1: true, 2: true}))
	plan, _ := downloader.DetectEpisodes(sess.Files())
	plan.BatchSize = 2
	if err := sess.SetSequence(plan); err != nil {
		t.Fatal(err)
	}
	m := sized(t, initialModel(mgr, ".", "", nil), 120, 50)
	if !m.rows[0].seq.WindowDone {
		t.Fatalf("batch 1 should be done: %+v", m.rows[0].seq)
	}
	m = pressKey(t, m, runes("n"))
	if got := sess.Sequence().BatchStart; got != 2 {
		t.Fatalf("n in the list: batch start %d, want 2", got)
	}
	if !strings.Contains(m.flash, "E03–E04") {
		t.Errorf("flash = %q", m.flash)
	}

	m = pressKey(t, m, tea.KeyMsg{Type: tea.KeyEnter})
	m = pressKey(t, m, runes("c"))
	if sess.Sequence().PauseAfterBatch {
		t.Fatal("c did not switch the plan to keep going")
	}
	m = pressKey(t, m, runes("e"))
	if m.viewMode != viewPlanEpisodes || m.planner.session != sess {
		t.Fatal("e did not open the planner for the torrent")
	}
	if m.planner.pause {
		t.Fatal("the planner did not start from the torrent's plan")
	}
	m = pressKey(t, m, tea.KeyMsg{Type: tea.KeyEsc})
	if m.viewMode != viewDetail {
		t.Fatal("esc did not return to details")
	}
}

func TestConfirmScreenOffersPlanner(t *testing.T) {
	files := seasonFiles(5, nil)
	mgr, sess, hash := newSeasonSession(t, files)
	plan, ok := downloader.DetectEpisodes(files)
	if !ok {
		t.Fatal("season not detected")
	}
	item := pendingItem{rawURL: "x.torrent", displayName: "Show.S01", infoHashHex: hash, isDuplicate: true, files: files, episodes: plan}
	m := initialModel(mgr, ".", "", []pendingItem{item})
	for _, th := range themes {
		m.theme = th
		for _, w := range []int{40, 100} {
			m = sized(t, m, w, 40)
			view := ansi.Strip(m.View())
			assertFits(t, view, w, th.name, "confirm")
			if w >= 100 && (!strings.Contains(view, "This looks like a season") || !strings.Contains(view, "In episodes, 3 at a time")) {
				t.Fatalf("%s confirm screen does not offer the planner:\n%s", th.name, view)
			}
		}
	}
	m = sized(t, m, 120, 40)

	m = pressKey(t, m, runes("s"))
	if m.viewMode != viewPlanEpisodes {
		t.Fatalf("s opened view %v", m.viewMode)
	}
	for _, th := range themes {
		m.theme = th
		assertFits(t, ansi.Strip(m.View()), 120, th.name, "planner")
	}
	view := ansi.Strip(m.View())
	for _, want := range []string{"Plan Episodes", "pause here", "First batch", "+1 sub"} {
		if !strings.Contains(view, want) {
			t.Errorf("planner lacks %q:\n%s", want, view)
		}
	}

	m = pressKey(t, m, runes("l"))                     // batch 4
	m = pressKey(t, m, runes("j"))                     // select E02
	m = pressKey(t, m, runes(" "))                     // leave E02 out
	m = pressKey(t, m, runes("J"))                     // move it after E03
	m = pressKey(t, m, tea.KeyMsg{Type: tea.KeyEnter}) // apply to the existing torrent
	if m.viewMode == viewPlanEpisodes {
		t.Fatal("enter did not leave the planner")
	}
	got := sess.Sequence()
	if got == nil {
		t.Fatal("no plan installed")
	}
	var labels []string
	for _, ep := range got.Episodes {
		labels = append(labels, ep.Label)
	}
	if strings.Join(labels, ",") != "E01,E03,E04,E05" || got.BatchSize != 4 {
		t.Fatalf("plan = %v batch %d", labels, got.BatchSize)
	}
	excluded := map[int]bool{}
	for _, f := range got.Excluded {
		excluded[f] = true
	}
	if !excluded[1] || !excluded[6] {
		t.Fatalf("excluded = %v, want E02 (1) and the sample (6)", got.Excluded)
	}
	prios := sess.GetFilePriorities()
	if prios[1] != downloader.PrioritySkip || prios[0] != downloader.PriorityHigh || prios[5] != downloader.PriorityHigh {
		t.Fatalf("priorities = %v (E01 and its subtitle first, E02 skipped)", prios)
	}
}

func TestPlannerEditKeepsProgress(t *testing.T) {
	files := seasonFiles(6, nil)
	detected, _ := downloader.DetectEpisodes(files)
	existing := detected.Clone()
	existing.Episodes = existing.Episodes[:5] // E06 left out
	existing.BatchStart = 3
	existing.PlayCursor = 2
	p := newPlanner("x", files, detected, existing)
	if len(p.rows) != 6 || p.rows[5].include {
		t.Fatalf("E06 should come back unticked: %+v", p.rows)
	}
	// Move E01 to the end: E04 must still start the current batch.
	p.rows = append(p.rows[1:5], p.rows[0], p.rows[5])
	plan := p.plan()
	if plan.Episodes[plan.BatchStart].Label != "E04" || plan.Episodes[plan.PlayCursor].Label != "E03" {
		t.Fatalf("batch start %d play %d in %+v", plan.BatchStart, plan.PlayCursor, plan.Episodes)
	}
}

func TestNextPlayable(t *testing.T) {
	st := downloader.SequenceStatus{Items: []downloader.SequenceEpisodeStatus{{Done: true}, {Done: true}, {}}}
	for cursor, want := range map[int]int{0: 0, 1: 1, 2: 1, 3: 1} {
		st.PlayCursor = cursor
		if got, ok := nextPlayable(st); !ok || got != want {
			t.Errorf("cursor %d: got %d %v, want %d", cursor, got, ok, want)
		}
	}
	if _, ok := nextPlayable(downloader.SequenceStatus{Items: []downloader.SequenceEpisodeStatus{{}}}); ok {
		t.Error("nothing ready, but an episode to play")
	}
}

// TestMagnetSeasonOffersEpisodes: a magnet has no file list at confirm time,
// so a season-like name alone offers "s", which adds the torrent with its
// episodes planned for when the list arrives.
func TestMagnetSeasonOffersEpisodes(t *testing.T) {
	mgr := downloader.NewTorrentManager()
	t.Cleanup(mgr.Close)
	m := sized(t, initialModel(mgr, t.TempDir(), "", nil), 120, 40)
	const season = "magnet:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567&dn=The+Murder+of+JonBenet+Ramsey+S01+DUAL+1080p+WEB+H265-YTO"
	const movie = "magnet:?xt=urn:btih:89abcdef0123456789abcdef0123456789abcdef&dn=Some.Movie.2019.1080p"
	updated, _ := m.Update(addTorrentMsg{msg: socketMessage{Items: []string{season, movie}, Confirm: true}})
	m = updated.(model)
	if m.viewMode != viewAddConfirm || len(m.pendingItems) != 2 {
		t.Fatalf("view %v with %d pending", m.viewMode, len(m.pendingItems))
	}
	if !m.pendingItems[0].magnetSeason || m.pendingItems[1].magnetSeason {
		t.Fatalf("season flags = %v, %v", m.pendingItems[0].magnetSeason, m.pendingItems[1].magnetSeason)
	}
	for _, th := range themes {
		m.theme = th
		for _, w := range []int{40, 120} {
			m = sized(t, m, w, 40)
			view := ansi.Strip(m.View())
			assertFits(t, view, w, th.name, "magnet confirm")
			if w == 120 && (!strings.Contains(view, "This looks like a season") || !strings.Contains(view, "[s] In episodes, 3 at a time")) {
				t.Fatalf("%s: magnet confirm does not offer episodes:\n%s", th.name, view)
			}
		}
	}
	m = sized(t, m, 120, 40)
	updated, cmd := m.Update(runes("s"))
	m = updated.(model)
	if cmd == nil || !m.confirmAddBusy {
		t.Fatal("s did not start adding the magnet")
	}

	// The plain movie is offered as before.
	m.confirmAddBusy = false
	m.advancePending()
	if view := ansi.Strip(m.View()); strings.Contains(view, "season") || strings.Contains(view, "[s]") {
		t.Fatalf("a movie magnet offers episodes:\n%s", view)
	}
}

func TestPendingPlanNote(t *testing.T) {
	for _, th := range themes {
		note := ansi.Strip(sequenceRowNote(th.styles, downloader.SequenceSummary{Pending: true, Focus: -1}, 80))
		if !strings.Contains(note, "planned when the file list arrives") {
			t.Errorf("%s: pending note = %q", th.name, note)
		}
	}
}
