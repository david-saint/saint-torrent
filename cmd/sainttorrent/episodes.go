package main

import (
	"errors"
	"fmt"
	"path/filepath"
	"strings"

	tea "github.com/charmbracelet/bubbletea"
	"sainttorrent/pkg/downloader"
	"sainttorrent/pkg/torrent"
)

// Episode batches in the TUI: the planner screen (from the add-confirm screen
// or a torrent's details), the keys that drive a plan, and the theme-neutral
// pieces every theme draws a sequenced torrent with. Each theme wraps these in
// its own framing; the styles come from the active theme.

// plannerRow is one episode on the planner screen.
type plannerRow struct {
	ep      downloader.SequenceEpisode
	include bool
	name    string // display path inside the torrent
	size    int64
}

// planner is the state of the planner screen.
type planner struct {
	name string
	rows []plannerRow
	// excluded are files the plan leaves out besides unticked episodes
	// (samples, release clutter).
	excluded []int
	batch    int
	pause    bool
	sel      int

	// session is set when editing the plan of a torrent already in the list;
	// otherwise the planner belongs to the add-confirm item pendingIdx.
	session    *downloader.Session
	pendingIdx int
	// carried over from the plan being edited, matched by file
	batchStartFile int
	playFile       int
}

// newPlanner builds the planner for files. detected is DetectEpisodes' plan for
// them; existing, if not nil, is the plan being edited, whose order, choices
// and settings win.
func newPlanner(name string, files []torrent.File, detected, existing *downloader.SequencePlan) planner {
	p := planner{
		name:           name,
		batch:          detected.BatchSize,
		pause:          detected.PauseAfterBatch,
		excluded:       append([]int(nil), detected.Excluded...),
		batchStartFile: -1,
		playFile:       -1,
	}
	row := func(ep downloader.SequenceEpisode, include bool) plannerRow {
		r := plannerRow{ep: ep, include: include}
		if ep.File >= 0 && ep.File < len(files) {
			r.name = displayText(filepath.Join(files[ep.File].Path...))
			r.size = files[ep.File].Length
		}
		return r
	}
	inPlan := map[int]bool{}
	if existing != nil && len(existing.Episodes) > 0 {
		p.batch = existing.BatchSize
		p.pause = existing.PauseAfterBatch
		for _, ep := range existing.Episodes {
			inPlan[ep.File] = true
			p.rows = append(p.rows, row(ep, true))
		}
		if existing.BatchStart < len(existing.Episodes) {
			p.batchStartFile = existing.Episodes[existing.BatchStart].File
		}
		if existing.PlayCursor < len(existing.Episodes) {
			p.playFile = existing.Episodes[existing.PlayCursor].File
		}
		// Detected episodes the plan left out come back unticked; the plan's
		// own Excluded list holds them too, so they are not excluded twice.
		left := map[int]bool{}
		for _, ep := range detected.Episodes {
			if !inPlan[ep.File] {
				p.rows = append(p.rows, row(ep, false))
				left[ep.File] = true
			}
		}
		p.excluded = p.excluded[:0]
		for _, f := range existing.Excluded {
			if !left[f] {
				p.excluded = append(p.excluded, f)
			}
		}
	} else {
		for _, ep := range detected.Episodes {
			p.rows = append(p.rows, row(ep, true))
		}
	}
	if p.batch < 1 {
		p.batch = downloader.DefaultSequenceBatchSize
	}
	return p
}

func (p *planner) included() int {
	n := 0
	for _, r := range p.rows {
		if r.include {
			n++
		}
	}
	return n
}

// plan turns the planner's choices into a sequence plan, or nil when no
// episode is ticked.
func (p *planner) plan() *downloader.SequencePlan {
	out := &downloader.SequencePlan{BatchSize: p.batch, PauseAfterBatch: p.pause}
	out.Excluded = append(out.Excluded, p.excluded...)
	for _, r := range p.rows {
		if !r.include {
			out.Excluded = append(out.Excluded, r.ep.File)
			out.Excluded = append(out.Excluded, r.ep.Companions...)
			continue
		}
		if r.ep.File == p.batchStartFile {
			out.BatchStart = len(out.Episodes)
		}
		if r.ep.File == p.playFile {
			out.PlayCursor = len(out.Episodes)
		}
		out.Episodes = append(out.Episodes, r.ep)
	}
	if len(out.Episodes) == 0 {
		return nil
	}
	return out
}

// plannerLine is one line of the planner's episode list: an episode row or the
// pause line before a batch.
type plannerLine struct {
	row       int // index into rows, -1 for a pause line
	batch     int // the batch the row belongs to (1-based), or that starts after the pause line
	batchPos  int // position of the row in its batch
	batchSize int // episodes in its batch
}

func (p *planner) lines() []plannerLine {
	count := p.included()
	var out []plannerLine
	k, b := 0, 0
	for i, r := range p.rows {
		if !r.include {
			out = append(out, plannerLine{row: i})
			continue
		}
		if p.pause && k > 0 && k%p.batch == 0 {
			b++
			out = append(out, plannerLine{row: -1, batch: b + 1})
		}
		pos := k
		if p.pause {
			pos = k % p.batch
		}
		size := count
		if p.pause {
			size = min(p.batch, count-(k-pos))
		}
		out = append(out, plannerLine{row: i, batch: b + 1, batchPos: pos, batchSize: size})
		k++
	}
	return out
}

func (m *model) openPlannerForPending() tea.Cmd {
	if m.pendingIdx >= len(m.pendingItems) {
		return nil
	}
	item := m.pendingItems[m.pendingIdx]
	if item.magnetSeason {
		return m.addMagnetInEpisodes(item)
	}
	if item.episodes == nil {
		return nil
	}
	var existing *downloader.SequencePlan
	if item.isDuplicate {
		if s := m.manager.GetSession(item.infoHashHex); s != nil {
			existing = s.Sequence()
		}
	}
	p := newPlanner(item.displayName, item.files, item.episodes, existing)
	p.pendingIdx = m.pendingIdx
	m.planner = p
	m.viewMode = viewPlanEpisodes
	return nil
}

// addMagnetInEpisodes adds a magnet link whose episodes are planned (default
// batch, pausing after each) as soon as its file list arrives.
func (m *model) addMagnetInEpisodes(item pendingItem) tea.Cmd {
	batch := downloader.DefaultSequenceBatchSize
	if item.isDuplicate {
		if s := m.manager.GetSession(item.infoHashHex); s != nil {
			if s.Sequence() == nil {
				s.PlanEpisodesWhenKnown(batch, true)
			}
			s.Resume()
		}
		m.refreshSessions()
		m.advancePending()
		return nil
	}
	m.confirmAddBusy = true
	mgr, raw, paths := m.manager, item.rawURL, item.pathOptions()
	return func() tea.Msg {
		sess, err := addTorrentWithDownloadPaths(mgr, raw, paths)
		if err != nil {
			return addFinishedMsg{origin: addFromConfirm, err: err}
		}
		sess.PlanEpisodesWhenKnown(batch, true)
		sess.Start()
		return addFinishedMsg{origin: addFromConfirm}
	}
}

// openPlannerForSession opens the planner for the selected torrent, or flashes
// why it cannot.
func (m *model) openPlannerForSession() {
	s, ok := m.selectedSession()
	if !ok {
		return
	}
	if s.IsMetadataMode() {
		m.flash = "Episodes can be planned once the file list arrives"
		return
	}
	files := s.Files()
	detected, found := downloader.DetectEpisodes(files)
	existing := s.Sequence()
	if !found && existing == nil {
		m.flash = "No episodes found in this torrent"
		return
	}
	if !found {
		detected = &downloader.SequencePlan{BatchSize: downloader.DefaultSequenceBatchSize, PauseAfterBatch: true}
	}
	p := newPlanner(displayText(s.Name()), files, detected, existing)
	p.session = s
	m.planner = p
	m.viewMode = viewPlanEpisodes
}

// addTorrentWithPlanCmd adds item like addTorrentsCmd and installs plan before
// the torrent starts, so no unplanned episode is ever requested.
func addTorrentWithPlanCmd(mgr *downloader.TorrentManager, item string, paths downloadPathOptions, plan *downloader.SequencePlan) tea.Cmd {
	return func() tea.Msg {
		sess, err := addTorrentWithDownloadPaths(mgr, item, paths)
		if err != nil {
			return addFinishedMsg{origin: addFromConfirm, err: err}
		}
		planErr := sess.SetSequence(plan)
		sess.Start()
		if planErr != nil {
			return addFinishedMsg{origin: addFromConfirm, err: fmt.Errorf("added, but the episode plan was not applied: %w", planErr)}
		}
		return addFinishedMsg{origin: addFromConfirm}
	}
}

// updatePlanner handles a key on the planner screen.
func (m model) updatePlanner(key string) (tea.Model, tea.Cmd) {
	p := &m.planner
	moveSel := func(d int) {
		if len(p.rows) > 0 {
			p.sel = clamp(p.sel+d, 0, len(p.rows)-1)
		}
	}
	back := func() {
		if p.session != nil {
			m.viewMode = viewDetail
		} else {
			m.viewMode = viewAddConfirm
		}
	}
	switch key {
	case "q", "ctrl+c":
		m.quitting = true
		m.resolveRemainingPending(fmt.Errorf("client shutting down"))
		return m, tea.Quit
	case "esc":
		back()
	case "up", "k":
		moveSel(-1)
	case "down", "j":
		moveSel(1)
	case "pgup":
		moveSel(-max(1, m.plannerRowCapacity()-1))
	case "pgdown":
		moveSel(max(1, m.plannerRowCapacity()-1))
	case "home":
		p.sel = 0
	case "end":
		p.sel = max(0, len(p.rows)-1)
	case " ", "x":
		if p.sel < len(p.rows) {
			p.rows[p.sel].include = !p.rows[p.sel].include
		}
	case "K", "shift+up":
		if p.sel > 0 && p.sel < len(p.rows) {
			p.rows[p.sel-1], p.rows[p.sel] = p.rows[p.sel], p.rows[p.sel-1]
			p.sel--
		}
	case "J", "shift+down":
		if p.sel+1 < len(p.rows) {
			p.rows[p.sel+1], p.rows[p.sel] = p.rows[p.sel], p.rows[p.sel+1]
			p.sel++
		}
	case "left", "-", "h":
		p.batch = max(1, p.batch-1)
	case "right", "+", "=", "l":
		p.batch = min(max(1, len(p.rows)), p.batch+1)
	case "p":
		p.pause = !p.pause
	case "enter":
		plan := p.plan()
		if plan == nil {
			m.flash = "Tick at least one episode"
			return m, nil
		}
		if p.session != nil {
			if err := p.session.SetSequence(plan); err != nil {
				m.flash = fmt.Sprintf("Couldn't plan episodes: %v", err)
			} else {
				m.flash = "Episode plan saved"
			}
			m.viewMode = viewDetail
			m.buildSnapshots()
			return m, nil
		}
		if p.pendingIdx != m.pendingIdx || m.pendingIdx >= len(m.pendingItems) || m.confirmAddBusy {
			m.viewMode = viewAddConfirm
			return m, nil
		}
		item := m.pendingItems[m.pendingIdx]
		m.viewMode = viewAddConfirm
		if item.isDuplicate {
			if s := m.manager.GetSession(item.infoHashHex); s != nil {
				if err := s.SetSequence(plan); err != nil {
					m.flash = fmt.Sprintf("Couldn't plan episodes: %v", err)
				}
				s.Resume()
			}
			m.refreshSessions()
			m.advancePending()
			return m, nil
		}
		m.confirmAddBusy = true
		return m, addTorrentWithPlanCmd(m.manager, item.rawURL, item.pathOptions(), plan)
	}
	return m, nil
}

// plannerHelp is the planner's key list.
func (m model) plannerHelp() string {
	start := "Start"
	if m.planner.session != nil {
		start = "Save plan"
	}
	return renderHelp([][2]string{
		{"enter", start}, {"←/→", "Batch size"}, {"p", "Pause / keep going"},
		{"space", "Include"}, {"↑/↓", "Select"}, {"J/K", "Move down/up"},
		{"esc", "Back"}, {"q", "Quit"},
	}, helpColumns, m.theme.styles, m.width)
}

// plannerChrome is the planner's line count around the episode list.
const plannerChrome = 9

func (m model) plannerRowCapacity() int {
	height := m.height
	if height <= 0 {
		height = defaultViewHeight
	}
	rows := height - lineCount(m.secondaryBanner()) - plannerChrome - lineCount(m.plannerHelp())
	return max(3, rows)
}

func (m model) viewPlanner() string {
	st := m.theme.styles
	bw := bodyWidth(m.width)
	g := gutterStr(m.width)
	p := m.planner

	var sb strings.Builder
	label := "Plan Episodes: "
	sb.WriteString(g + st.Header.Render("Plan Episodes:") + " " + truncateRight(p.name, bw-dispWidth(label)) + "\n")
	sb.WriteString(dividerLine(st, m.width) + "\n")

	batch := st.AccentBold.Render(fmt.Sprintf("‹ %d ›", p.batch))
	if !p.pause {
		batch = st.Dim.Render(fmt.Sprintf("‹ %d ›", p.batch))
	}
	sb.WriteString(g + st.Dim.Render("Batch size        ") + batch + " " + st.Muted.Render("episodes") + "\n")
	pauseOpt, goOpt := st.Emphasis.Render("● Pause and wait for me"), st.Dim.Render("○ Keep going")
	if !p.pause {
		pauseOpt, goOpt = st.Dim.Render("○ Pause and wait for me"), st.Emphasis.Render("● Keep going")
	}
	sb.WriteString(g + st.Dim.Render("After each batch  ") + pauseOpt + "   " + goOpt + "\n\n")

	const sizeW, batchW = 9, 12
	nameW := max(8, bw-(2+4+4+sizeW+1+batchW))
	sb.WriteString(g + st.Dim.Render(truncateRight(padTo("", 2+4)+padTo("#", 4)+padTo("FILE", nameW)+" "+padTo("SIZE", sizeW)+"BATCH", bw)) + "\n")

	lines := p.lines()
	selLine := 0
	for i, l := range lines {
		if l.row == p.sel {
			selLine = i
		}
	}
	start, end := visibleSessionRange(len(lines), selLine, m.plannerRowCapacity())
	num := 0
	for i := 0; i < start; i++ {
		if lines[i].row >= 0 {
			num++
		}
	}
	for _, l := range lines[start:end] {
		if l.row < 0 {
			sb.WriteString(g + st.Muted.Render(truncateRight("      ‖ pause here · press n for batch "+fmt.Sprint(l.batch), bw)) + "\n")
			continue
		}
		num++
		r := p.rows[l.row]
		box, boxSt := "[x]", st.Accent
		textSt := st.Primary
		bracket := ""
		if !r.include {
			box, boxSt, textSt = "[ ]", st.Dim, st.Faint
			bracket = "left out"
		} else {
			switch {
			case l.batchSize == 1:
				bracket = "─ " + fmt.Sprint(l.batch)
			case l.batchPos == 0:
				bracket = "┐ " + fmt.Sprint(l.batch)
			case l.batchPos == l.batchSize-1:
				bracket = "┘"
			default:
				bracket = "│"
			}
			if !p.pause && l.batchPos == 0 {
				bracket = "┐ in order"
			}
		}
		name := r.name
		if n := len(r.ep.Companions); n > 0 {
			name += fmt.Sprintf(" +%d sub", n)
		}
		marker := "  "
		if l.row == p.sel {
			marker = "▏ "
			textSt = st.Emphasis
		}
		line := st.Accent.Render(marker) + boxSt.Render(box) + " " +
			textSt.Render(padTo(fmt.Sprintf("%02d", num), 4)+padTo(truncateMiddle(name, nameW-1), nameW)+" "+padTo(formatBytes(r.size), sizeW)) +
			st.Accent.Render(bracket)
		sb.WriteString(g + truncateRight(line, bw) + "\n")
	}
	if len(p.rows) == 0 {
		sb.WriteString(g + st.Muted.Render("No episodes.") + "\n")
	}
	sb.WriteString(dividerLine(st, m.width) + "\n")
	sb.WriteString(g + truncateRight(m.plannerSummary(), bw) + "\n\n")
	if m.flash != "" {
		sb.WriteString(g + st.Warn.Render(truncateRight(sanitizeText(m.flash), bw)) + "\n")
	}
	sb.WriteString(m.plannerHelp())
	sb.WriteString("\n")
	return sb.String()
}

func (m model) plannerSummary() string {
	st := m.theme.styles
	p := m.planner
	plan := p.plan()
	if plan == nil {
		return st.Muted.Render("No episode ticked")
	}
	var total, first int64
	for i, ep := range plan.Episodes {
		size := int64(0)
		for _, r := range p.rows {
			if r.ep.File == ep.File {
				size = r.size
			}
		}
		total += size
		if !p.pause || i < p.batch {
			first += size
		}
	}
	n := len(plan.Episodes)
	if !p.pause {
		return st.Dim.Render("Downloads  ") + st.Emphasis.Render("everything, in order") + st.Dim.Render("   ·   ") +
			st.Muted.Render(fmt.Sprintf("%d episodes back to back · %s in all", n, formatBytes(total)))
	}
	firstN := min(p.batch, n)
	label := plan.Episodes[0].Label
	if firstN > 1 {
		label += "–" + plan.Episodes[firstN-1].Label
	}
	batches := (n + p.batch - 1) / p.batch
	return st.Dim.Render("First batch  ") + st.Emphasis.Render(label+"  "+formatBytes(first)) + st.Dim.Render("   ·   ") +
		st.Muted.Render(fmt.Sprintf("%d batches · %d episodes · %s in all", batches, n, formatBytes(total)))
}

// --- driving a plan from the list and details ------------------------------

// sequenceNextBatch opens the next batch of the selected torrent's plan.
func (m *model) sequenceNextBatch() {
	s, ok := m.selectedSession()
	if !ok {
		return
	}
	row, _ := m.selectedRow()
	if !row.seq.Active {
		return
	}
	if !row.seq.PauseAfterBatch || row.seq.NextFirstLabel == "" {
		m.flash = "No batch left to start"
		return
	}
	if s.SequenceNextBatch() {
		m.flash = "Started " + labelRange(row.seq.NextFirstLabel, row.seq.NextLastLabel)
		if s.IsPaused() {
			s.Resume()
		}
		m.buildSnapshots()
	}
}

// sequenceTogglePause switches the selected plan between pausing after each
// batch and keeping going.
func (m *model) sequenceTogglePause() {
	s, ok := m.selectedSession()
	if !ok {
		return
	}
	row, _ := m.selectedRow()
	if !row.seq.Active {
		return
	}
	pause := !row.seq.PauseAfterBatch
	if s.SetSequencePauseAfterBatch(pause) {
		if pause {
			m.flash = "Pausing after each batch again"
		} else {
			m.flash = "Keeping going: every episode, in order"
		}
		m.buildSnapshots()
	}
}

// nextPlayable returns the index of the episode "play" opens: the first ready
// one at or after the play cursor, else the last ready one before it. ok is
// false when none is ready.
func nextPlayable(st downloader.SequenceStatus) (int, bool) {
	for i := st.PlayCursor; i < len(st.Items); i++ {
		if st.Items[i].Done {
			return i, true
		}
	}
	for i := min(st.PlayCursor, len(st.Items)) - 1; i >= 0; i-- {
		if st.Items[i].Done {
			return i, true
		}
	}
	return -1, false
}

// sequencePlay opens the next ready episode of the selected torrent in the
// system's default player.
func (m *model) sequencePlay() {
	s, ok := m.selectedSession()
	if !ok {
		return
	}
	st := s.SequenceStatus()
	if !st.Active {
		return
	}
	i, ok := nextPlayable(st)
	if !ok {
		label := "The first episode"
		if st.Focus >= 0 {
			label = st.FocusLabel
		}
		m.flash = label + " isn't ready yet"
		return
	}
	item := st.Items[i]
	path := filepath.Join(append([]string{s.DownloadDir()}, item.Path...)...)
	if err := openInDefaultApp(path); err != nil {
		m.flash = fmt.Sprintf("Couldn't play %s: %v", item.Label, err)
		return
	}
	m.flash = "Playing " + item.Label
	s.SetSequencePlayCursor(i + 1)
}

// errNotAbsolute keeps a relative path from being taken for an option.
var errNotAbsolute = errors.New("not an absolute path")

// openInDefaultApp opens path with the platform's default application. Like
// revealInFileManager it returns once the helper has started.
func openInDefaultApp(path string) error {
	if !filepath.IsAbs(path) {
		return errNotAbsolute
	}
	cmd, err := openCommand(path)
	if err != nil {
		return err
	}
	if err := cmd.Start(); err != nil {
		return err
	}
	go func() { _ = cmd.Wait() }()
	return nil
}

// --- shared rendering -------------------------------------------------------

func labelRange(first, last string) string {
	if last == "" || last == first {
		return first
	}
	return first + "–" + last
}

// sequenceRowNote is the one-line state of a sequenced torrent under its row
// in the list, or "" for a torrent without a plan.
func sequenceRowNote(st styles, seq downloader.SequenceSummary, w int) string {
	if seq.Pending && !seq.Active && w >= 8 {
		return truncateRight(st.Muted.Render("◌ ")+st.Primary.Render("Episodes will be planned when the file list arrives"), w)
	}
	if !seq.Active || w < 8 {
		return ""
	}
	dot := st.Dim.Render("  ·  ")
	var s string
	switch {
	case seq.Finished:
		s = st.Accent.Render("✓ ") + st.Emphasis.Render(fmt.Sprintf("All %d episodes ready", seq.Episodes))
	case seq.WindowDone:
		s = st.Muted.Render("‖ ") + st.Emphasis.Render(fmt.Sprintf("Batch %d done", seq.BatchIndex)) + dot +
			st.Accent.Render(fmt.Sprintf("%d ready", seq.Ready)) + dot +
			st.Primary.Render("n") + st.Muted.Render(" starts "+labelRange(seq.NextFirstLabel, seq.NextLastLabel))
	default:
		s = st.Accent.Render("⏵ ") + st.Emphasis.Render(fmt.Sprintf("%s of %d", seq.FocusLabel, seq.Episodes))
		if seq.PauseAfterBatch {
			s += dot + st.Muted.Render(fmt.Sprintf("batch %d of %d (%s)", seq.BatchIndex, seq.BatchCount, labelRange(seq.FirstLabel, seq.LastLabel)))
		} else {
			s += dot + st.Muted.Render("in order")
		}
		if seq.Ready > 0 {
			s += dot + st.Accent.Render(fmt.Sprintf("%d ready to watch", seq.Ready))
		}
		if seq.PauseAfterBatch && seq.NextFirstLabel != "" {
			s += dot + st.Dim.Render("pauses after "+seq.LastLabel)
		}
	}
	return truncateRight(s, w)
}

// sequenceDetailLines renders a plan's section of the detail view at width w:
// a title line and one line per row, unprefixed (each theme frames them).
func sequenceDetailLines(st styles, seq downloader.SequenceStatus, w int) (title string, lines []string) {
	if !seq.Active || len(seq.Items) == 0 {
		return "", nil
	}
	right := "in order, no pauses"
	if seq.PauseAfterBatch {
		right = fmt.Sprintf("batch %d of %d  ·  %d per batch  ·  pauses after each", seq.BatchIndex, seq.BatchCount, seq.BatchSize)
	}
	title = st.Dim.Render("SEQUENCE")
	if pad := w - dispWidth("SEQUENCE") - dispWidth(right); pad >= 2 {
		title += strings.Repeat(" ", pad) + st.Dim.Render(right)
	}

	const labelW, sizeW, stateW = 8, 9, 16
	meterW := 16
	if w < 72 {
		meterW = 0
	}
	nameW := w - 2 - labelW - sizeW - stateW - 2
	if meterW > 0 {
		nameW -= meterW + 1
	}
	nameW = max(4, nameW)

	epLine := func(i int, held bool) string {
		it := seq.Items[i]
		marker := "  "
		labelSt, textSt := st.Primary, st.Primary
		switch {
		case held:
			labelSt, textSt = st.Faint, st.Faint
		case i == seq.Focus:
			marker = "⏵ "
			labelSt, textSt = st.Bold, st.Emphasis
		}
		name := ""
		if len(it.Path) > 0 {
			name = displayText(it.Path[len(it.Path)-1])
		}
		line := st.Accent.Render(marker) + labelSt.Render(padTo(truncateRight(it.Label, labelW-1), labelW)) +
			textSt.Render(padTo(truncateMiddle(name, nameW-1), nameW)) + " " +
			st.Muted.Render(padTo(formatBytes(it.Length), sizeW))
		if meterW > 0 {
			if held {
				line += st.Faint.Render(strings.Repeat("·", meterW)) + " "
			} else {
				line += hairBar(it.Progress*100, meterW, st.Accent, st.Track) + " "
			}
		}
		var state string
		switch {
		case it.Done:
			state = st.AccentBold.Render("✓ ready")
		case held:
			state = st.Dim.Render("held")
		case i == seq.Focus:
			state = st.Emphasis.Render(fmt.Sprintf("%.0f%%", it.Progress*100))
		case i == seq.Next:
			state = st.Primary.Render(fmt.Sprintf("%.0f%%  spare peers", it.Progress*100))
		default:
			state = st.Muted.Render(fmt.Sprintf("%.0f%%  queued", it.Progress*100))
		}
		return truncateRight(line+state, w)
	}

	n := len(seq.Items)
	end := seq.WindowEnd
	// Collapse the leading run of finished episodes (before the current batch)
	// into one line.
	lead := 0
	limit := seq.BatchStart
	if !seq.PauseAfterBatch {
		limit = max(0, seq.Focus-1)
		if seq.Focus < 0 {
			limit = n - 1
		}
	}
	for lead < limit && seq.Items[lead].Done {
		lead++
	}
	if lead >= 2 {
		lines = append(lines, st.Accent.Render("  ✓ ")+st.Primary.Render(labelRange(seq.Items[0].Label, seq.Items[lead-1].Label))+
			st.Muted.Render(fmt.Sprintf("  %d episodes ready", lead)))
	} else {
		lead = 0
	}
	const maxShown = 12
	shown := 0
	for i := lead; i < end; i++ {
		if shown == maxShown {
			lines = append(lines, st.Muted.Render(fmt.Sprintf("  … %d more in order", end-i)))
			break
		}
		lines = append(lines, epLine(i, false))
		shown++
	}
	if end < n {
		text := "‖ pause here"
		hint := " n starts " + labelRange(seq.NextFirstLabel, seq.NextLastLabel) + " now"
		if seq.WindowDone {
			text = "‖ batch done, waiting for you"
			hint = " n starts " + labelRange(seq.NextFirstLabel, seq.NextLastLabel)
		}
		rule := max(0, w-dispWidth(text)-dispWidth(hint)-4)
		lines = append(lines, st.Dim.Render("── ")+st.Emphasis.Render(text)+" "+st.Dim.Render(strings.Repeat("─", rule))+st.Muted.Render(hint))
		nextEnd := min(n, end+seq.BatchSize)
		for i := end; i < nextEnd; i++ {
			lines = append(lines, epLine(i, true))
		}
		if nextEnd < n {
			var rest int64
			for i := nextEnd; i < n; i++ {
				rest += seq.Items[i].Length
			}
			lines = append(lines, st.Faint.Render("  "+padTo(labelRange(seq.Items[nextEnd].Label, seq.Items[n-1].Label), labelW))+
				st.Faint.Render(fmt.Sprintf("%d more episodes · %s", n-nextEnd, formatBytes(rest))))
		}
	}
	return title, lines
}

// sequenceDetailKeys are the detail view's keys for a torrent's plan.
func sequenceDetailKeys(d detailSnapshot) [][2]string {
	if d.row.metadataMode {
		return nil
	}
	seq := d.seq
	if !seq.Active {
		if !d.multiFile {
			return nil
		}
		return [][2]string{{"e", "Plan episodes"}}
	}
	var keys [][2]string
	if seq.PauseAfterBatch && seq.NextFirstLabel != "" {
		keys = append(keys, [2]string{"n", "Next batch"})
	}
	if i, ok := nextPlayable(seq); ok {
		keys = append(keys, [2]string{"w", "Play " + seq.Items[i].Label})
	}
	if seq.PauseAfterBatch {
		keys = append(keys, [2]string{"c", "Keep going"})
	} else {
		keys = append(keys, [2]string{"c", "Pause per batch"})
	}
	keys = append(keys, [2]string{"e", "Edit plan"})
	return keys
}

// withSequenceKeys inserts the plan keys into a detail key list after the
// "space" entry.
func withSequenceKeys(base [][2]string, d detailSnapshot) [][2]string {
	extra := sequenceDetailKeys(d)
	if len(extra) == 0 {
		return base
	}
	out := make([][2]string, 0, len(base)+len(extra))
	inserted := false
	for _, kv := range base {
		out = append(out, kv)
		if kv[0] == "space" && !inserted {
			out = append(out, extra...)
			inserted = true
		}
	}
	if !inserted {
		out = append(out, extra...)
	}
	return out
}

// withListSequenceKey adds "n Next batch" to the list's keys when the
// selected torrent has a batch to start.
func withListSequenceKey(base [][2]string, m *model) [][2]string {
	row, ok := m.selectedRow()
	if !ok || !row.seq.Active || !row.seq.PauseAfterBatch || row.seq.NextFirstLabel == "" {
		return base
	}
	out := make([][2]string, 0, len(base)+1)
	for _, kv := range base {
		out = append(out, kv)
		if kv[0] == "space" {
			out = append(out, [2]string{"n", "Next batch"})
		}
	}
	return out
}

// anySequenced reports whether a row shows a plan note (one more line).
func anySequenced(rows []sessionRow) bool {
	for _, r := range rows {
		if r.seq.Active || r.seq.Pending {
			return true
		}
	}
	return false
}
