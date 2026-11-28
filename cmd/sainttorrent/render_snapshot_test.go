package main

import (
	"strings"
	"testing"
	"time"

	"github.com/charmbracelet/x/ansi"
	"sainttorrent/pkg/downloader"
)

// naivePieceMap is the pre-optimization renderer: one Render call per piece. The
// batched renderPieceMap must produce output that is visually identical (same
// glyphs, same line breaks) once ANSI styling is stripped.
func naivePieceMap(st styles, states []downloader.PieceState, perRow int, g, have, downloading, pending string) string {
	if perRow < 1 {
		perRow = 1
	}
	var pm strings.Builder
	for i, state := range states {
		if i%perRow == 0 {
			if i > 0 {
				pm.WriteString("\n")
			}
			pm.WriteString(g)
		}
		switch state {
		case downloader.PieceCompleted:
			pm.WriteString(st.PieceHave.Render(have))
		case downloader.PieceDownloading:
			pm.WriteString(st.PieceDownloading.Render(downloading))
		default:
			pm.WriteString(st.PiecePending.Render(pending))
		}
	}
	return pm.String()
}

func TestRenderPieceMapMatchesNaive(t *testing.T) {
	st := draculaStyles()
	states := []downloader.PieceState{
		downloader.PieceCompleted, downloader.PieceCompleted, downloader.PieceDownloading,
		downloader.PieceEmpty, downloader.PieceEmpty, downloader.PieceCompleted,
		downloader.PieceDownloading, downloader.PieceEmpty, downloader.PieceCompleted,
		downloader.PieceCompleted,
	}
	for _, states := range [][]downloader.PieceState{nil, states[:1], states} {
		for _, perRow := range []int{1, 2, 3, 4, 100} {
			got := renderPieceMap(st, states, perRow, "  ", "█", "░", ".")
			want := naivePieceMap(st, states, perRow, "  ", "█", "░", ".")
			if ansi.Strip(got) != ansi.Strip(want) {
				t.Fatalf("perRow=%d stripped mismatch:\n got=%q\nwant=%q",
					perRow, ansi.Strip(got), ansi.Strip(want))
			}
			if strings.Count(got, "\n") != strings.Count(want, "\n") {
				t.Fatalf("perRow=%d newline count: got=%d want=%d",
					perRow, strings.Count(got, "\n"), strings.Count(want, "\n"))
			}
		}
	}
}

func TestPulseStyleForIsCachedAndQuantized(t *testing.T) {
	// GetForeground reports the configured color regardless of the terminal color
	// profile (Render() would strip color when the test has no TTY).
	//
	// Same opacity bucket resolves to the same cached shade.
	a := pulseStyleFor("#50fa7b", 0.800)
	b := pulseStyleFor("#50fa7b", 0.810) // 0.80*24 and 0.81*24 both floor to bucket 19
	if a.GetForeground() != b.GetForeground() {
		t.Fatalf("expected close opacities in one bucket to share a shade: %v vs %v",
			a.GetForeground(), b.GetForeground())
	}
	// Far-apart opacities land in different buckets and get different shades.
	lo := pulseStyleFor("#50fa7b", 0.40)
	hi := pulseStyleFor("#50fa7b", 0.99)
	if lo.GetForeground() == hi.GetForeground() {
		t.Fatalf("expected distinct shades for far-apart opacities")
	}
}

func TestAnimPausesWhenNothingAnimates(t *testing.T) {
	mgr, _ := newResponsiveTestManager(t)
	m := initialModel(mgr, ".", "", nil)

	// List view + a downloading torrent: the pulse loop should run.
	if !m.wantAnim() {
		t.Fatal("expected wantAnim in list view with a downloading torrent")
	}
	um, cmd := m.Update(animMsg(time.Now()))
	m = um.(model)
	if cmd == nil {
		t.Fatal("animMsg should reschedule while a download is visible")
	}

	// The detail view does not animate: the loop must stop.
	m.viewMode = viewDetail
	um, cmd = m.Update(animMsg(time.Now()))
	m = um.(model)
	if cmd != nil {
		t.Fatal("animMsg should stop the loop in a non-animated view")
	}
	if m.animRunning {
		t.Fatal("animRunning should be cleared once the loop stops")
	}
}

func TestTickStartsAndGuardsAnimLoop(t *testing.T) {
	mgr, _ := newResponsiveTestManager(t)
	m := initialModel(mgr, ".", "", nil)
	m.animRunning = false

	// A data tick while downloading in the list view (re)starts the pulse loop.
	um, cmd := m.Update(tickMsg(time.Now()))
	m = um.(model)
	if !m.animRunning {
		t.Fatal("tick should start the anim loop while downloading in the list view")
	}
	if cmd == nil {
		t.Fatal("tick should return commands")
	}

	// A second tick must not spawn a duplicate loop; the guard keeps it single.
	um, _ = m.Update(tickMsg(time.Now()))
	m = um.(model)
	if !m.animRunning {
		t.Fatal("animRunning should remain true across ticks")
	}
}

func TestAnimStaysIdleWithoutDownloads(t *testing.T) {
	mgr := downloader.NewTorrentManager()
	t.Cleanup(mgr.Close)
	m := initialModel(mgr, ".", "", nil)

	if m.wantAnim() {
		t.Fatal("did not expect wantAnim with no sessions")
	}
	um, cmd := m.Update(tickMsg(time.Now()))
	m = um.(model)
	if m.animRunning {
		t.Fatal("idle client must not start the pulse loop")
	}
	if cmd == nil {
		t.Fatal("tick should still reschedule the data tick")
	}
	// An in-flight animMsg (e.g. from before the last download finished) stops.
	_, cmd = m.Update(animMsg(time.Now()))
	if cmd != nil {
		t.Fatal("animMsg should not reschedule when nothing animates")
	}
}

func TestCheckingShowsDiskProgressWhilePaused(t *testing.T) {
	snap := downloader.SessionSnapshot{
		Name: "Completed torrent", Status: "Checking", Paused: true, TotalSize: 8 << 30, Percent: 25,
		Verification: downloader.VerificationSnapshot{Active: true, CheckedBytes: 2 << 30, TotalBytes: 8 << 30, BytesPerSecond: 32 << 20},
	}
	row := rowFromSnapshot(nil, snap)
	if row.eta != "~3m 12s" {
		t.Fatalf("checking ETA %q", row.eta)
	}
	if row.speedText() == "paused" || !strings.Contains(row.speedText(), "32") {
		t.Fatalf("checking speed %q", row.speedText())
	}
	if row.checkingPercent() != 25 {
		t.Fatalf("checking percent %v", row.checkingPercent())
	}
	for _, th := range []*theme{monoTheme, draculaTheme, blueprintTheme, sumiTheme} {
		m := &model{width: 120, theme: th}
		var view string
		switch th {
		case monoTheme:
			view = monoRow(m, th.styles, listColumns(120), false, row)
		case draculaTheme:
			view = dracRow(th.styles, listColumns(120), false, row)
		case blueprintTheme:
			view = blueprintRow(m, th.styles, listColumns(120), false, row)
		case sumiTheme:
			view = sumiRow(m, th.styles, listColumns(120), false, row)
		}
		plain := ansi.Strip(view)
		if !strings.Contains(plain, "CHECKING") || strings.Contains(plain, "paused") {
			t.Fatalf("checking row (%s): %s", th.name, plain)
		}
	}
	queued := downloader.SessionSnapshot{
		Name: "Queued torrent", Status: "Queued", Paused: true, TotalSize: 8 << 30,
		Verification: downloader.VerificationSnapshot{Active: true, Queued: true, TotalBytes: 8 << 30},
	}
	qrow := rowFromSnapshot(nil, queued)
	if qrow.speedText() != "queued" {
		t.Fatalf("queued speed %q", qrow.speedText())
	}
	if !strings.HasPrefix(qrow.checkingText(), "Queued for checking") {
		t.Fatalf("queued detail %q", qrow.checkingText())
	}
	for _, th := range []*theme{monoTheme, draculaTheme, blueprintTheme, sumiTheme} {
		m := &model{width: 120, theme: th}
		var view string
		switch th {
		case monoTheme:
			view = monoRow(m, th.styles, listColumns(120), false, qrow)
		case draculaTheme:
			view = dracRow(th.styles, listColumns(120), false, qrow)
		case blueprintTheme:
			view = blueprintRow(m, th.styles, listColumns(120), false, qrow)
		case sumiTheme:
			view = sumiRow(m, th.styles, listColumns(120), false, qrow)
		}
		plain := ansi.Strip(view)
		if !strings.Contains(plain, "QUEUED") || strings.Contains(plain, "DOWNLOADING") {
			t.Fatalf("queued row (%s): %s", th.name, plain)
		}
	}
	if !parseCLIArgs([]string{"--recheck"}).verifyOnStartup {
		t.Fatal("--recheck did not enable startup verification")
	}
	if parseCLIArgs(nil).verifyOnStartup {
		t.Fatal("full verification should be opt-in")
	}
}

// TestNewThemesRenderFromSnapshotsWithoutLiveSessions verifies that blueprint
// and sumi render both List and Detail views purely from cached snapshots
// (with nil manager, nil sessions, and nil row.session), across all states and
// widths, without panicking or exceeding the outer width budget.
func TestNewThemesRenderFromSnapshotsWithoutLiveSessions(t *testing.T) {
	rows := []sessionRow{
		rowFromSnapshot(nil, downloader.SessionSnapshot{
			Name:          "archlinux-2026.11.01-x86_64.iso",
			InfoHash:      [20]byte{0x7a, 0x9c, 0x4e, 0x21},
			TotalSize:     1267015352,
			Percent:       68.4,
			Status:        "Downloading",
			DownloadSpeed: 44879052,
			UploadSpeed:   3565158,
			UploadedBytes: 192937984,
		}),
		rowFromSnapshot(nil, downloader.SessionSnapshot{
			Name:          "debian-13.2.0-amd64-DVD-1.iso",
			InfoHash:      [20]byte{0x11, 0x22, 0x33, 0x44},
			TotalSize:     4123168604,
			Percent:       100,
			Status:        "Seeding",
			Completed:     true,
			UploadSpeed:   11744051,
			UploadedBytes: 10114647818,
		}),
		rowFromSnapshot(nil, downloader.SessionSnapshot{
			Name:      "Blender-4.5-OpenMovie.mkv",
			InfoHash:  [20]byte{0x55, 0x66, 0x77, 0x88},
			TotalSize: 15676630630,
			Percent:   41.2,
			Status:    "Checking",
			Verification: downloader.VerificationSnapshot{
				Active:         true,
				TotalBytes:     15676630630,
				CheckedBytes:   6458771820,
				BytesPerSecond: 327680000,
			},
		}),
		rowFromSnapshot(nil, downloader.SessionSnapshot{
			Name:      "ubuntu-26.04.1-desktop-amd64.iso",
			InfoHash:  [20]byte{0x99, 0xaa, 0xbb, 0xcc},
			TotalSize: 6345814179,
			Percent:   23.5,
			Status:    "Paused",
			Paused:    true,
		}),
		rowFromSnapshot(nil, downloader.SessionSnapshot{
			Name:         "magnet:?xt=urn:btih:8f4e2b91",
			InfoHash:     [20]byte{0x8f, 0x4e, 0x2b, 0x91},
			Status:       "Metadata",
			MetadataMode: true,
		}),
		{
			name:        "wikipedia_en_all_maxi.zim",
			infoHashHex: "deadbeef00000000000000000000000000000000",
			totalSize:   109951162777,
			percent:     12.1,
			status:      "Error",
			eta:         "—",
			lastErrText: "disk full: no space left on device",
		},
	}

	pieces := make([]downloader.PieceState, 64)
	for i := range pieces {
		switch {
		case i < 40:
			pieces[i] = downloader.PieceCompleted
		case i < 48:
			pieces[i] = downloader.PieceDownloading
		default:
			pieces[i] = downloader.PieceEmpty
		}
	}
	detail := detailSnapshot{
		valid:       true,
		row:         rows[0],
		pieceStates: pieces,
		seeders:     142,
		leechers:    38,
		completed:   1840,
		uploadPeers: downloader.UploadPeerStats{Interested: 6, Unchoked: 4},
		peers: []downloader.PeerState{
			{IP: "185.199.108.42", Port: 51413, Active: true, DownloadSpeed: 14 * 1024 * 1024, UploadSpeed: 512 * 1024, Interested: true},
			{IP: "91.198.174.19", Port: 6881, Active: true, Choked: true, DownloadSpeed: 0, UploadSpeed: 128 * 1024},
		},
	}

	for _, th := range []*theme{blueprintTheme, sumiTheme} {
		for _, w := range []int{40, 80, 115} {
			m := &model{
				width:       w,
				height:      34,
				theme:       th,
				rows:        rows,
				selectedIdx: 0,
				detail:      detail,
				startupWarn: "startup warning",
				flash:       "Theme: " + th.label,
			}

			listOut := th.renderList(m)
			plainList := ansi.Strip(listOut)
			if !strings.Contains(plainList, "archlinux") {
				t.Fatalf("theme=%s w=%d list missing first row:\n%s", th.name, w, plainList)
			}
			for i, ln := range strings.Split(listOut, "\n") {
				if ansi.StringWidth(ln) > outerWidth(w) {
					t.Errorf("theme=%s w=%d list line %d width %d > %d: %q",
						th.name, w, i, ansi.StringWidth(ln), outerWidth(w), ansi.Strip(ln))
				}
			}

			detailOut := th.renderDetails(m)
			plainDetail := ansi.Strip(detailOut)
			peerWant := "185.199.108"
			if w >= 80 {
				peerWant = "185.199.108.42"
			}
			if !strings.Contains(plainDetail, "archlinux") || !strings.Contains(plainDetail, peerWant) {
				t.Fatalf("theme=%s w=%d detail missing expected snapshot fields:\n%s", th.name, w, plainDetail)
			}
			for i, ln := range strings.Split(detailOut, "\n") {
				if ansi.StringWidth(ln) > outerWidth(w) {
					t.Errorf("theme=%s w=%d detail line %d width %d > %d: %q",
						th.name, w, i, ansi.StringWidth(ln), outerWidth(w), ansi.Strip(ln))
				}
			}

			// Empty list & invalid detail snapshots must also render safely.
			emptyModel := &model{width: w, height: 24, theme: th}
			if out := ansi.Strip(th.renderList(emptyModel)); !strings.Contains(out, "Press [a]") {
				t.Fatalf("theme=%s w=%d empty list missing add hint:\n%s", th.name, w, out)
			}
			if out := ansi.Strip(th.renderDetails(emptyModel)); strings.TrimSpace(out) == "" {
				t.Fatalf("theme=%s w=%d invalid detail rendered empty output", th.name, w)
			}
		}
	}
}

func TestBlueprintDetailLayoutAndPieceMatrix(t *testing.T) {
	row := rowFromSnapshot(nil, downloader.SessionSnapshot{
		Name:          "archlinux-2026.11.01-x86_64.iso",
		InfoHash:      [20]byte{0x7a, 0x9c, 0x4e, 0x21},
		TotalSize:     1267015352,
		Percent:       68.4,
		Status:        "Downloading",
		DownloadSpeed: 44879052,
		UploadSpeed:   3565158,
		UploadedBytes: 192937984,
	})
	pieces := make([]downloader.PieceState, 1024)
	for i := range pieces {
		switch {
		case i < 700:
			pieces[i] = downloader.PieceCompleted
		case i < 720:
			pieces[i] = downloader.PieceDownloading
		default:
			pieces[i] = downloader.PieceEmpty
		}
	}
	detail := detailSnapshot{
		valid:       true,
		row:         row,
		pieceStates: pieces,
		seeders:     142,
		leechers:    38,
		completed:   1840,
		uploadPeers: downloader.UploadPeerStats{Interested: 6, Unchoked: 4},
		peers: []downloader.PeerState{
			{IP: "185.199.108.42", Port: 51413, Active: true, DownloadSpeed: 14 * 1024 * 1024, UploadSpeed: 512 * 1024, Interested: true},
		},
	}

	// bw=90 (m.width=94) previously clipped right-column ETA/FLOW/PEERS and list subtitle PORT.
	m := &model{
		width:       94,
		height:      34,
		theme:       blueprintTheme,
		rows:        []sessionRow{row},
		selectedIdx: 0,
		detail:      detail,
	}

	plainList := ansi.Strip(blueprintTheme.renderList(m))
	if listLines := strings.Split(plainList, "\n"); len(listLines) > 2 && strings.Contains(listLines[2], "…") {
		t.Errorf("blueprint list subtitle clipped at width=94 (bw=90): %q", listLines[2])
	}

	plainDetail := ansi.Strip(blueprintTheme.renderDetails(m))
	for _, want := range []string{"ETA ~8s", "1 LINKED (6 INT / 4 SLOTS)", "PIECE MATRIX [1024 PIECES]"} {
		if !strings.Contains(plainDetail, want) {
			t.Errorf("blueprint detail at width=94 missing %q:\n%s", want, plainDetail)
		}
	}
	if strings.Contains(plainDetail, "BLOCKS]") {
		t.Errorf("blueprint piece matrix should label PIECES, not BLOCKS")
	}
	peerPos := strings.Index(plainDetail, "ACTIVE PEER SCHEMATIC")
	matrixPos := strings.Index(plainDetail, "PIECE MATRIX")
	if peerPos < 0 || matrixPos < 0 || peerPos >= matrixPos {
		t.Errorf("expected ACTIVE PEER SCHEMATIC (%d) before PIECE MATRIX (%d)", peerPos, matrixPos)
	}

	for _, w := range []int{40, 80, 94, 115} {
		m.width = w
		out := blueprintTheme.renderDetails(m)
		for i, ln := range strings.Split(out, "\n") {
			if ansi.StringWidth(ln) > outerWidth(w) {
				t.Errorf("blueprint detail (1024 pieces) w=%d line %d width %d > %d: %q",
					w, i, ansi.StringWidth(ln), outerWidth(w), ansi.Strip(ln))
			}
		}
	}
}
