package downloader

import (
	"encoding/json"
	"fmt"
	"math/rand"
	"reflect"
	"sync/atomic"
	"testing"

	"sainttorrent/pkg/torrent"
)

// newSequenceSession builds a session over files of the given lengths, all
// PriorityNormal, with piece length pieceLen.
func newSequenceSession(t *testing.T, pieceLen int64, lengths []int64) *Session {
	t.Helper()
	prios := make([]FilePriority, len(lengths))
	for i := range prios {
		prios[i] = PriorityNormal
	}
	return newTestSessionBuilder(t, pieceLen, lengths, prios)
}

func planOf(n, batch int, pause bool) *SequencePlan {
	p := &SequencePlan{BatchSize: batch, PauseAfterBatch: pause}
	for i := 0; i < n; i++ {
		p.Episodes = append(p.Episodes, SequenceEpisode{File: i, Label: "E0" + string(rune('1'+i))})
	}
	return p
}

// completeFile marks every piece of file f complete, in a shuffled order.
func completeFile(t *testing.T, s *Session, f int, rng *rand.Rand) {
	t.Helper()
	s.mu.Lock()
	first, last, ok := s.filePieceRangeLocked(f)
	s.mu.Unlock()
	if !ok {
		t.Fatalf("file %d has no pieces", f)
	}
	order := make([]int64, 0, last-first+1)
	for i := first; i <= last; i++ {
		order = append(order, i)
	}
	rng.Shuffle(len(order), func(i, j int) { order[i], order[j] = order[j], order[i] })
	for _, idx := range order {
		s.markPieceCompleted(idx)
	}
}

func wantPriorities(t *testing.T, s *Session, want ...FilePriority) {
	t.Helper()
	if got := s.GetFilePriorities(); !reflect.DeepEqual(got, want) {
		t.Fatalf("priorities = %v, want %v", got, want)
	}
}

const (
	pS = PrioritySkip
	pL = PriorityLow
	pN = PriorityNormal
	pH = PriorityHigh
)

func TestSequenceWalksBatchesInOrder(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	// Lengths that are not piece multiples, so files share boundary pieces.
	s := newSequenceSession(t, 16, []int64{50, 40, 70, 33, 64, 20})
	var notified atomic.Int32
	s.OnStateChange = func() { notified.Add(1) }

	if err := s.SetSequence(planOf(6, 2, true)); err != nil {
		t.Fatal(err)
	}
	wantPriorities(t, s, pH, pN, pS, pS, pS, pS)
	sum := s.Snapshot().Sequence
	if !sum.Active || sum.Focus != 0 || sum.WindowEnd != 2 || sum.BatchIndex != 1 || sum.BatchCount != 3 {
		t.Fatalf("summary = %+v", sum)
	}

	before := notified.Load()
	completeFile(t, s, 0, rng)
	wantPriorities(t, s, pN, pH, pS, pS, pS, pS)
	if notified.Load() == before {
		t.Fatal("finishing an episode did not notify OnStateChange")
	}

	completeFile(t, s, 1, rng)
	wantPriorities(t, s, pN, pN, pS, pS, pS, pS)
	sum = s.Snapshot().Sequence
	if !sum.WindowDone || sum.Finished || sum.Ready != 2 || sum.NextFirstLabel != "E03" {
		t.Fatalf("summary after batch 1 = %+v", sum)
	}
	if !s.IsCompleted() {
		t.Fatal("a finished batch should leave nothing wanted")
	}

	if !s.SequenceNextBatch() {
		t.Fatal("SequenceNextBatch refused with episodes left")
	}
	wantPriorities(t, s, pN, pN, pH, pN, pS, pS)
	if s.IsCompleted() {
		t.Fatal("the next batch should be wanted")
	}

	// Without pauses every remaining episode is wanted, in order.
	if !s.SetSequencePauseAfterBatch(false) {
		t.Fatal("switching to keep going changed nothing")
	}
	wantPriorities(t, s, pN, pN, pH, pN, pL, pL)
	for f := 2; f < 6; f++ {
		completeFile(t, s, f, rng)
	}
	sum = s.Snapshot().Sequence
	if !sum.Finished || sum.Focus != -1 {
		t.Fatalf("summary at the end = %+v", sum)
	}
	if s.SequenceNextBatch() {
		t.Fatal("SequenceNextBatch with nothing left reported a change")
	}
}

func TestSequenceCursorWaitsForItsPiece(t *testing.T) {
	s := newSequenceSession(t, 16, []int64{64, 64, 64})
	if err := s.SetSequence(planOf(3, 3, true)); err != nil {
		t.Fatal(err)
	}
	wantPriorities(t, s, pH, pN, pL)
	// Pieces 1..3 of episode 1 complete first; the plan must not move until
	// piece 0 does, and then must see the whole file is done.
	for _, idx := range []int64{3, 1, 2} {
		s.markPieceCompleted(idx)
	}
	wantPriorities(t, s, pH, pN, pL)
	s.markPieceCompleted(0)
	wantPriorities(t, s, pN, pH, pN)
}

func TestSequenceNextBatchBeforeBatchFinishes(t *testing.T) {
	s := newSequenceSession(t, 16, []int64{32, 32, 32, 32})
	if err := s.SetSequence(planOf(4, 2, true)); err != nil {
		t.Fatal(err)
	}
	if !s.SequenceNextBatch() {
		t.Fatal("next batch refused")
	}
	// The unfinished first batch still comes first.
	wantPriorities(t, s, pH, pN, pL, pL)
	if sum := s.Snapshot().Sequence; sum.BatchIndex != 2 || sum.FirstLabel != "E03" || sum.LastLabel != "E04" {
		t.Fatalf("summary = %+v", sum)
	}
}

func TestSequenceCompanionsAndExcluded(t *testing.T) {
	// 0,1 episodes; 2,3 their subtitles; 4 a sample.
	s := newSequenceSession(t, 16, []int64{64, 64, 4, 4, 32})
	plan := &SequencePlan{
		Episodes: []SequenceEpisode{
			{File: 0, Companions: []int{2}, Label: "E01"},
			{File: 1, Companions: []int{3}, Label: "E02"},
		},
		BatchSize:       1,
		PauseAfterBatch: true,
		Excluded:        []int{4},
	}
	if err := s.SetSequence(plan); err != nil {
		t.Fatal(err)
	}
	wantPriorities(t, s, pH, pS, pH, pS, pS)

	// The plan is the session's own copy.
	plan.Episodes[0].Companions[0] = 99
	if got := s.Sequence().Episodes[0].Companions[0]; got != 2 {
		t.Fatalf("session plan shares caller memory: companion %d", got)
	}

	// Clearing the plan wants its files again; excluded files stay skipped.
	if err := s.SetSequence(nil); err != nil {
		t.Fatal(err)
	}
	wantPriorities(t, s, pN, pN, pN, pN, pS)
	if s.Snapshot().Sequence.Active {
		t.Fatal("cleared plan still active")
	}
}

func TestSequenceRejectsBadPlans(t *testing.T) {
	s := newSequenceSession(t, 16, []int64{32, 32})
	for name, plan := range map[string]*SequencePlan{
		"empty":        {},
		"out of range": {Episodes: []SequenceEpisode{{File: 5}}},
		"duplicate":    {Episodes: []SequenceEpisode{{File: 0}, {File: 0}}},
		"companion":    {Episodes: []SequenceEpisode{{File: 0, Companions: []int{0}}}},
	} {
		if err := s.SetSequence(plan); err == nil {
			t.Errorf("%s: plan accepted", name)
		}
	}
	wantPriorities(t, s, pN, pN)
}

func TestSequencePersistsAndRestores(t *testing.T) {
	s := newSequenceSession(t, 16, []int64{32, 32, 32})
	plan := planOf(3, 1, true)
	plan.BatchStart = 1
	plan.PlayCursor = 1
	if err := s.SetSequence(plan); err != nil {
		t.Fatal(err)
	}
	data, err := json.Marshal(PersistedTorrent{Sequence: s.Sequence()})
	if err != nil {
		t.Fatal(err)
	}
	var back PersistedTorrent
	if err := json.Unmarshal(data, &back); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(back.Sequence, s.Sequence()) {
		t.Fatalf("round trip = %+v, want %+v", back.Sequence, s.Sequence())
	}

	r := newSequenceSession(t, 16, []int64{32, 32, 32})
	r.restoreSequence(back.Sequence)
	// Episode 1 (index 0) is before the batch and incomplete: it comes first.
	wantPriorities(t, r, pH, pN, pS)

	// A plan restored before metadata waits for the file list.
	m := &Session{metadataMode: true}
	m.restoreSequence(back.Sequence)
	if m.sequence != nil || m.pendingSequence == nil {
		t.Fatal("a metadata-mode session should keep the plan pending")
	}
	if got := m.Sequence(); got == nil || got.BatchStart != 1 {
		t.Fatalf("pending plan not reported: %+v", got)
	}
}

func TestSequenceRecomputesAfterVerify(t *testing.T) {
	s := newSequenceSession(t, 16, []int64{32, 32})
	if err := s.SetSequence(planOf(2, 2, true)); err != nil {
		t.Fatal(err)
	}
	// Pieces of episode 1 appear without markPieceCompleted, as a recheck
	// would set them.
	s.mu.Lock()
	s.PieceStates[0], s.PieceStates[1] = PieceCompleted, PieceCompleted
	s.verifying = true
	s.mu.Unlock()
	s.finishVerify()
	wantPriorities(t, s, pN, pH)
}

func TestSequenceStatusProgress(t *testing.T) {
	s := newSequenceSession(t, 16, []int64{64, 64})
	if err := s.SetSequence(planOf(2, 1, true)); err != nil {
		t.Fatal(err)
	}
	s.markPieceCompleted(1)
	st := s.SequenceStatus()
	if len(st.Items) != 2 || st.Items[0].Progress != 0.25 || st.Items[0].Done || !st.Items[0].Wanted || st.Items[1].Wanted {
		t.Fatalf("status = %+v", st)
	}
	if st.Focus != 0 || st.Next != -1 {
		t.Fatalf("focus/next = %d/%d", st.Focus, st.Next)
	}
}

func TestDetectEpisodes(t *testing.T) {
	f := func(path ...string) torrent.File { return torrent.File{Length: 10, Path: path} }
	files := []torrent.File{
		f("Show.S01", "Show.S01E10.1080p.x264.mkv"),
		f("Show.S01", "Show.S01E02.1080p.x264.mkv"),
		f("Show.S01", "Show.S01E01.1080p.x264.mkv"),
		f("Show.S01", "Show.S01E01.1080p.x264.en.srt"),
		f("Show.S01", "Subs", "Show.S01E02.1080p.x264", "2_English.srt"),
		f("Show.S01", "Sample", "show.s01e01.sample.mkv"),
		f("Show.S01", "Show.S01.nfo"),
		f("Show.S01", "cover.jpg"),
		f("Show.S01", "Show.S01E10.1080p.x264.en.forced.srt"),
		{Length: 5, Path: []string{".pad", "5"}, Pad: true},
	}
	plan, ok := DetectEpisodes(files)
	if !ok {
		t.Fatal("season not detected")
	}
	var order, labels []string
	for _, ep := range plan.Episodes {
		order = append(order, files[ep.File].Path[1])
		labels = append(labels, ep.Label)
	}
	wantOrder := []string{"Show.S01E01.1080p.x264.mkv", "Show.S01E02.1080p.x264.mkv", "Show.S01E10.1080p.x264.mkv"}
	if !reflect.DeepEqual(order, wantOrder) {
		t.Fatalf("order = %v", order)
	}
	if !reflect.DeepEqual(labels, []string{"E01", "E02", "E10"}) {
		t.Fatalf("labels = %v", labels)
	}
	wantComp := [][]int{{3}, {4}, {8}}
	for i, ep := range plan.Episodes {
		if !reflect.DeepEqual(ep.Companions, wantComp[i]) {
			t.Errorf("episode %d companions = %v, want %v", i, ep.Companions, wantComp[i])
		}
	}
	if !reflect.DeepEqual(plan.Excluded, []int{5, 6}) {
		t.Fatalf("excluded = %v (cover art should stay untouched)", plan.Excluded)
	}
	if !plan.PauseAfterBatch || plan.BatchSize != DefaultSequenceBatchSize {
		t.Fatalf("defaults = %+v", plan)
	}
}

func TestDetectEpisodesFormats(t *testing.T) {
	cases := []struct {
		name   string
		paths  [][]string
		labels []string
	}{
		{"NxNN", [][]string{{"a", "show 1x03.mp4"}, {"a", "show 1x01.mp4"}}, []string{"E01", "E03"}},
		{"episode word", [][]string{{"a", "Episode 12.mkv"}, {"a", "Episode 2.mkv"}}, []string{"E02", "E12"}},
		{"multi season", [][]string{{"S02", "x.S02E01.mkv"}, {"S01", "x.S01E09.mkv"}}, []string{"S01E09", "S02E01"}},
		{"natural order", [][]string{{"a", "Part 10.mkv"}, {"a", "Part 2.mkv"}, {"a", "Part 1.mkv"}}, []string{"#1", "#2", "#3"}},
		{"resolution is not an episode", [][]string{{"a", "Movie.1920x1080.B.mkv"}, {"a", "Movie.1920x1080.A.mkv"}}, []string{"#1", "#2"}},
	}
	for _, c := range cases {
		var files []torrent.File
		for _, p := range c.paths {
			files = append(files, torrent.File{Length: 1, Path: p})
		}
		plan, ok := DetectEpisodes(files)
		if !ok {
			t.Errorf("%s: not detected", c.name)
			continue
		}
		var labels []string
		for _, ep := range plan.Episodes {
			labels = append(labels, ep.Label)
		}
		if !reflect.DeepEqual(labels, c.labels) {
			t.Errorf("%s: labels = %v, want %v", c.name, labels, c.labels)
		}
	}
	plan, _ := DetectEpisodes([]torrent.File{{Length: 1, Path: []string{"a", "Part 10.mkv"}}, {Length: 1, Path: []string{"a", "Part 2.mkv"}}})
	if plan.Episodes[0].File != 1 {
		t.Error("natural order put Part 10 before Part 2")
	}
	if _, ok := DetectEpisodes([]torrent.File{{Length: 1, Path: []string{"movie.mkv"}}, {Length: 1, Path: []string{"movie.srt"}}}); ok {
		t.Error("a single video is not a season")
	}
}

func TestLooksLikeSeasonName(t *testing.T) {
	for name, want := range map[string]bool{
		"The Murder of JonBenet Ramsey S01 DUAL 1080p WEB H265-YTO": true,
		"Show.S02.1080p.WEB-DL":          true,
		"Show Season 3 Complete 720p":    true,
		"Show S01-S03 1080p":             true,
		"Show.Complete.Series.1080p":     true,
		"Show.S01E05.1080p.WEB":          false,
		"Some.Movie.2019.1080p.BluRay":   false,
		"ubuntu-26.04-desktop-amd64.iso": false,
		"Album S1mple Tracks":            false,
	} {
		if got := LooksLikeSeasonName(name); got != want {
			t.Errorf("LooksLikeSeasonName(%q) = %v, want %v", name, got, want)
		}
	}
}

// TestPlanEpisodesWhenKnown: a plan asked for before metadata is detected and
// installed when the file list arrives; one asked for with the list known is
// installed at once; a torrent with no season is left alone.
func TestPlanEpisodesWhenKnown(t *testing.T) {
	// Metadata already known: detected now.
	s := newSequenceSession(t, 16, []int64{32, 32, 32, 32})
	s.mu.Lock()
	for i, name := range []string{"Show.S01E03.mkv", "Show.S01E01.mkv", "Show.S01E02.mkv", "sample.mkv"} {
		s.Torrent.Files[i].Path = []string{"Show.S01", name}
	}
	s.mu.Unlock()
	if !s.PlanEpisodesWhenKnown(2, true) {
		t.Fatal("plan not installed with the file list known")
	}
	wantPriorities(t, s, pS, pH, pN, pS)

	// Not a season: nothing installed, nothing skipped.
	n := newSequenceSession(t, 16, []int64{32, 32})
	if n.PlanEpisodesWhenKnown(3, true) {
		t.Fatal("a plan for files with no episodes")
	}
	wantPriorities(t, n, pN, pN)

	// Before metadata: pending, persisted, then installed on arrival.
	m := newSequenceSession(t, 16, []int64{32, 32, 32})
	m.mu.Lock()
	for i := range m.Torrent.Files {
		m.Torrent.Files[i].Path = []string{"Show.S01", fmt.Sprintf("Show.S01E%02d.mkv", i+1)}
	}
	m.metadataMode = true
	m.mu.Unlock()
	if m.PlanEpisodesWhenKnown(1, true) {
		t.Fatal("installed before metadata")
	}
	if !m.PendingEpisodePlan() {
		t.Fatal("no pending plan")
	}
	saved, err := json.Marshal(PersistedTorrent{Sequence: m.Sequence()})
	if err != nil {
		t.Fatal(err)
	}
	var back PersistedTorrent
	if err := json.Unmarshal(saved, &back); err != nil || back.Sequence == nil || back.Sequence.BatchSize != 1 {
		t.Fatalf("pending plan did not persist: %s (%v)", saved, err)
	}
	m.mu.Lock()
	m.metadataMode = false
	m.installPendingSequenceLocked()
	m.mu.Unlock()
	wantPriorities(t, m, pH, pS, pS)
	if m.PendingEpisodePlan() || !m.Snapshot().Sequence.Active {
		t.Fatal("pending plan not installed on metadata")
	}
}
