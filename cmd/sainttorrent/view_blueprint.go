package main

import (
	"fmt"
	"math"
	"strconv"
	"strings"

	"github.com/charmbracelet/lipgloss"
	"sainttorrent/pkg/downloader"
)

// view_blueprint.go renders the "CAD Blueprint" look: a precision forest-slate
// drafting board with an engineering title block (DWG: SAINT-01), crosshair
// corner junctions (┼/├/┤), bracketed status codes ([DL]/[SD]/[CK]/[PA]/[MD]/[ER]),
// dimension-tick progress meters (├═══╪───┤), a hex-offset piece matrix, and a
// structured drafting peer table.

const (
	bpFgMain   = "#DCEAE8"
	bpFgBright = "#F2FAF9"
	bpAccent   = "#E0A458"
	bpMuted    = "#8EB0AC"
	bpDim      = "#5E807D"
	bpBorder   = "#365552"
	bpSelBg    = "#163331"
	bpSeeding  = "#6FD4A8"
	bpMetadata = "#84C5CE"
	bpError    = "#E86F5A"
	bpInkDark  = "#0D1F1E"
)

// blueprintPalette holds pre-built selected-row styles (tinted with bpSelBg) so
// per-frame rendering allocates zero lipgloss.Style values on the hot path.
type blueprintPalette struct {
	selBg       lipgloss.Color
	selSpace    lipgloss.Style
	selAccent   lipgloss.Style
	selSeeding  lipgloss.Style
	selMuted    lipgloss.Style
	selDim      lipgloss.Style
	selBorder   lipgloss.Style
	selPrimary  lipgloss.Style
	selBright   lipgloss.Style
	selMetadata lipgloss.Style
	selError    lipgloss.Style
}

var bpPal = newBlueprintPalette()

func newBlueprintPalette() blueprintPalette {
	bg := lipgloss.Color(bpSelBg)
	mk := func(hex string) lipgloss.Style {
		return lipgloss.NewStyle().Foreground(lipgloss.Color(hex)).Background(bg)
	}
	return blueprintPalette{
		selBg:       bg,
		selSpace:    lipgloss.NewStyle().Background(bg),
		selAccent:   mk(bpAccent).Bold(true),
		selSeeding:  mk(bpSeeding).Bold(true),
		selMuted:    mk(bpMuted),
		selDim:      mk(bpDim),
		selBorder:   mk(bpBorder),
		selPrimary:  mk(bpFgMain),
		selBright:   mk(bpFgBright).Bold(true),
		selMetadata: mk(bpMetadata).Bold(true),
		selError:    mk(bpError).Bold(true),
	}
}

func blueprintStyles() styles {
	c := func(hex string) lipgloss.Color { return lipgloss.Color(hex) }
	fg := func(hex string) lipgloss.Style { return lipgloss.NewStyle().Foreground(c(hex)) }
	return styles{
		Title:     lipgloss.NewStyle().Bold(true).Foreground(c(bpFgBright)).Background(c(bpSelBg)).Padding(0, 1).MarginBottom(1),
		Header:    fg(bpAccent).Bold(true),
		Help:      fg(bpDim),
		Subtle:    fg(bpMuted),
		Info:      fg(bpSeeding),
		Warn:      fg(bpAccent),
		Error:     fg(bpError).Bold(true),
		Card:      lipgloss.NewStyle().Border(lipgloss.NormalBorder()).BorderForeground(c(bpBorder)).Padding(1).MarginBottom(1),
		PeersCard: lipgloss.NewStyle().Border(lipgloss.NormalBorder()).BorderForeground(c(bpAccent)).Padding(1).MarginBottom(1),

		SelectedRow: lipgloss.NewStyle().Background(c(bpSelBg)).Foreground(c(bpFgBright)).Bold(true),
		NormalRow:   fg(bpFgMain),

		StatusDownloading: fg(bpAccent).Bold(true),
		StatusSeeding:     fg(bpSeeding).Bold(true),
		StatusPaused:      fg(bpDim),
		StatusMetadata:    fg(bpMetadata).Bold(true),
		StatusError:       fg(bpError).Bold(true),

		PriorityNormal: lipgloss.NewStyle().Background(c(bpBorder)).Foreground(c(bpFgMain)).Bold(true),
		PriorityHigh:   lipgloss.NewStyle().Background(c(bpAccent)).Foreground(c(bpInkDark)).Bold(true),
		PrioritySkip:   lipgloss.NewStyle().Background(c(bpSelBg)).Foreground(c(bpDim)),

		Dim:              fg(bpDim),
		Faint:            fg(bpBorder),
		Muted:            fg(bpMuted),
		Primary:          fg(bpFgMain),
		Emphasis:         fg(bpFgBright),
		Bold:             fg(bpFgBright).Bold(true),
		Accent:           fg(bpAccent),
		AccentBold:       fg(bpAccent).Bold(true),
		Track:            fg(bpBorder),
		Hairline:         fg(bpBorder),
		PieceHave:        fg(bpFgMain),
		PieceDownloading: fg(bpAccent).Bold(true),
		PiecePending:     fg(bpDim),
		AccentHex:        bpAccent,
	}
}

// bpPadLeft left-pads s to w display cells after truncating to w.
func bpPadLeft(s string, w int) string {
	s = truncateRight(s, w)
	if d := w - dispWidth(s); d > 0 {
		return strings.Repeat(" ", d) + s
	}
	return s
}

// bpPadRight right-pads s to w display cells after truncating to w.
func bpPadRight(s string, w int) string {
	return padTo(truncateRight(s, w), w)
}

// bpRule renders a horizontal CAD border line of exact width bw.
func bpRule(st styles, bw int, left, fill, right string) string {
	if bw <= 0 {
		return ""
	}
	if bw == 1 {
		return st.Hairline.Render(fill)
	}
	if bw == 2 {
		return st.Hairline.Render(left + right)
	}
	return st.Hairline.Render(left + strings.Repeat(fill, bw-2) + right)
}

// bpFrameLine wraps content inside "│ " and " │" walls to exact display width bw.
// When selected is true, interior padding uses the selection band background.
func bpFrameLine(st styles, content string, bw int, selected bool) string {
	if bw <= 0 {
		return ""
	}
	if bw < 4 {
		return truncateRight(content, bw)
	}
	innerW := bw - 4
	if dispWidth(content) > innerW {
		content = truncateRight(content, innerW)
	}
	rem := innerW - dispWidth(content)
	if rem < 0 {
		rem = 0
	}
	bar := st.Hairline.Render("│")
	if selected {
		pad := bpPal.selSpace.Render(" ")
		if rem > 0 {
			return bar + pad + content + bpPal.selSpace.Render(strings.Repeat(" ", rem)) + pad + bar
		}
		return bar + pad + content + pad + bar
	}
	return bar + " " + content + strings.Repeat(" ", rem) + " " + bar
}

// bpDimBar renders a CAD dimension-tick progress meter: ├═════╪─────┤.
func bpDimBar(pct float64, width int, fillSt, trackSt lipgloss.Style) string {
	if width <= 0 {
		return ""
	}
	if width < 5 {
		return hairBar(pct, width, fillSt, trackSt)
	}
	inner := width - 2
	filled := clamp(int(math.Round(pct/100.0*float64(inner))), 0, inner)
	if filled == 0 {
		return trackSt.Render("├" + strings.Repeat("─", inner) + "┤")
	}
	if filled >= inner {
		return fillSt.Render("├" + strings.Repeat("═", inner) + "┤")
	}
	return fillSt.Render("├"+strings.Repeat("═", filled-1)+"╪") + trackSt.Render(strings.Repeat("─", inner-filled)+"┤")
}

// bpTitleBlock renders the top CAD engineering title block. When splitBelowCol > 0
// and bw is wide enough, the bottom crossbar merges the downward ┬ column junction
// with the title block's ┴ into one architectural rule.
func bpTitleBlock(st styles, bw int, g, dwg, sheet, subtitle string, splitBelowCol int) string {
	var sb strings.Builder
	if bw < 56 {
		sb.WriteString(g + bpRule(st, bw, "┼", "─", "┼") + "\n")
		title := st.Bold.Render("SAINT-TORRENT") + " " + st.AccentBold.Render("["+dwg+"]")
		sb.WriteString(g + bpFrameLine(st, title, bw, false) + "\n")
		sb.WriteString(g + bpRule(st, bw, "┼", "─", "┼") + "\n")
		return sb.String()
	}

	tbW := 24
	if bw >= 90 {
		tbW = 28
	}
	leftW := bw - tbW - 3
	bdr := st.Hairline

	sb.WriteString(g + bdr.Render("┼"+strings.Repeat("─", leftW)+"┬"+strings.Repeat("─", tbW)+"┼") + "\n")

	var l1 string
	if leftW >= 34 {
		l1 = " " + st.Bold.Render("SAINT-TORRENT") + st.Dim.Render(" // ") + st.AccentBold.Render("SWARM SCHEMATIC")
	} else {
		l1 = " " + st.Bold.Render(truncateRight("SAINT-TORRENT", leftW-2))
	}
	if dispWidth(l1) > leftW {
		l1 = truncateRight(l1, leftW)
	}
	l1Pad := max(0, leftW-dispWidth(l1))

	var r1 string
	if tbW >= 28 {
		r1 = " " + st.AccentBold.Render("DWG: "+dwg) + st.Dim.Render(" | SCALE 1:1")
	} else {
		r1 = " " + st.AccentBold.Render("DWG: "+dwg) + st.Dim.Render(" | 1:1")
	}
	if dispWidth(r1) > tbW {
		r1 = truncateRight(r1, tbW)
	}
	r1Pad := max(0, tbW-dispWidth(r1))
	sb.WriteString(g + bdr.Render("│") + l1 + strings.Repeat(" ", l1Pad) + bdr.Render("│") + r1 + strings.Repeat(" ", r1Pad) + bdr.Render("│") + "\n")

	l2 := " " + st.Muted.Render(truncateRight(subtitle, max(1, leftW-2)))
	if dispWidth(l2) > leftW {
		l2 = truncateRight(l2, leftW)
	}
	l2Pad := max(0, leftW-dispWidth(l2))

	r2 := " " + st.Dim.Render(truncateRight(sheet, max(1, tbW-2)))
	if dispWidth(r2) > tbW {
		r2 = truncateRight(r2, tbW)
	}
	r2Pad := max(0, tbW-dispWidth(r2))
	sb.WriteString(g + bdr.Render("│") + l2 + strings.Repeat(" ", l2Pad) + bdr.Render("│") + r2 + strings.Repeat(" ", r2Pad) + bdr.Render("│") + "\n")

	if splitBelowCol > 0 && splitBelowCol < leftW-1 {
		seg1 := splitBelowCol
		seg2 := leftW - splitBelowCol - 1
		sb.WriteString(g + bdr.Render("┼"+strings.Repeat("─", seg1)+"┬"+strings.Repeat("─", seg2)+"┴"+strings.Repeat("─", tbW)+"┼") + "\n")
	} else if splitBelowCol > 0 && splitBelowCol == leftW {
		sb.WriteString(g + bdr.Render("┼"+strings.Repeat("─", leftW)+"┼"+strings.Repeat("─", tbW)+"┼") + "\n")
	} else {
		sb.WriteString(g + bdr.Render("┼"+strings.Repeat("─", leftW)+"┴"+strings.Repeat("─", tbW)+"┼") + "\n")
	}
	return sb.String()
}

// bpColLayout holds the resolved column widths inside a CAD frame's interior.
type bpColLayout struct {
	codeW, nameW, sizeW, doneW, etaW, speedW       int
	showCode, showSize, showDone, showEta, showSpd bool
	foldSpeed                                      bool
}

// bpResolveCols adapts a listLayout to the frame's interior width innerW,
// strictly preserving col.showEta (so ETA appears at wide widths and vanishes
// when narrow) while guaranteeing all visible columns pack cleanly into innerW.
func bpResolveCols(innerW int, col listLayout) bpColLayout {
	l := bpColLayout{
		codeW:     5, // " [DL]" or "►[DL]"
		sizeW:     col.sizeW,
		doneW:     col.doneW,
		etaW:      col.etaW,
		speedW:    col.speedW,
		showCode:  col.showAct,
		showSize:  col.showSize,
		showDone:  col.showDone,
		showEta:   col.showEta,
		showSpd:   col.showSpeed,
		foldSpeed: col.foldSpeed,
	}
	if l.sizeW <= 0 {
		l.sizeW = 9
	}
	if l.doneW <= 0 {
		l.doneW = 6
	}
	if l.etaW <= 0 {
		l.etaW = 8
	}
	if l.speedW <= 0 {
		l.speedW = 11
	}

	calcFixed := func() (w, gaps int) {
		if l.showCode {
			w += l.codeW
			gaps++
		}
		if l.showSize {
			w += l.sizeW
			gaps++
		}
		if l.showDone {
			w += l.doneW
			gaps++
		}
		if l.showEta {
			w += l.etaW
			gaps++
		}
		if l.showSpd {
			w += l.speedW
			gaps++
		}
		return w, gaps
	}

	fixed, gaps := calcFixed()
	l.nameW = innerW - fixed - gaps
	for l.nameW < 1 {
		switch {
		case l.showEta:
			l.showEta = false
		case l.showSpd:
			l.showSpd = false
			l.foldSpeed = true
		case l.showSize:
			l.showSize = false
		case l.showCode:
			l.showCode = false
		case l.showDone:
			l.showDone = false
		default:
			l.nameW = max(1, innerW)
			return l
		}
		fixed, gaps = calcFixed()
		l.nameW = innerW - fixed - gaps
	}
	return l
}

func bpHeaderRow(cl bpColLayout) string {
	var b strings.Builder
	if cl.showCode {
		b.WriteString(bpPadRight("CODE", cl.codeW) + " ")
	}
	b.WriteString(bpPadRight("SPECIFICATION", cl.nameW))
	if cl.showSize {
		b.WriteString(" " + bpPadLeft("VOL", cl.sizeW))
	}
	if cl.showDone {
		b.WriteString(" " + bpPadLeft("DONE", cl.doneW))
	}
	if cl.showEta {
		b.WriteString(" " + bpPadLeft("ETA", cl.etaW))
	}
	if cl.showSpd {
		b.WriteString(" " + bpPadLeft("FLOW", cl.speedW))
	}
	return b.String()
}

func bpStatusBadge(st styles, status string, paused, selected bool) (string, lipgloss.Style) {
	switch status {
	case "Checking":
		if selected {
			return "[CK]", bpPal.selAccent
		}
		return "[CK]", st.AccentBold
	case "Queued":
		if selected {
			return "[QU]", bpPal.selMetadata
		}
		return "[QU]", st.StatusMetadata
	case "Paused":
		if selected {
			return "[PA]", bpPal.selDim
		}
		return "[PA]", st.StatusPaused
	case "Stopped":
		if selected {
			return "[ST]", bpPal.selDim
		}
		return "[ST]", st.StatusPaused
	case "Paused after crash":
		if selected {
			return "[CR]", bpPal.selError
		}
		return "[CR]", st.StatusError
	case "Seeding":
		if selected {
			return "[SD]", bpPal.selSeeding
		}
		return "[SD]", st.StatusSeeding
	case "Metadata":
		if selected {
			return "[MD]", bpPal.selMetadata
		}
		return "[MD]", st.StatusMetadata
	case "Error":
		if selected {
			return "[ER]", bpPal.selError
		}
		return "[ER]", st.StatusError
	default:
		if paused {
			if selected {
				return "[PA]", bpPal.selDim
			}
			return "[PA]", st.StatusPaused
		}
		if selected {
			return "[DL]", bpPal.selAccent
		}
		return "[DL]", st.StatusDownloading
	}
}

func bpBarFillStyle(st styles, row sessionRow, selected bool) lipgloss.Style {
	switch {
	case row.lastErrText != "" || row.status == "Error" || row.status == "Paused after crash":
		if selected {
			return bpPal.selError
		}
		return st.StatusError
	case row.verification.Active && !row.verification.Queued:
		if selected {
			return bpPal.selAccent
		}
		return st.Accent
	case row.verification.Queued || row.metadataMode:
		if selected {
			return bpPal.selMetadata
		}
		return st.StatusMetadata
	case row.paused || row.status == "Paused" || row.status == "Stopped":
		if selected {
			return bpPal.selDim
		}
		return st.Dim
	case row.status == "Seeding":
		if selected {
			return bpPal.selSeeding
		}
		return st.StatusSeeding
	default:
		if selected {
			return bpPal.selAccent
		}
		return st.Accent
	}
}

func renderListBlueprint(m *model) string {
	st := m.theme.styles
	bw := bodyWidth(m.width)
	g := gutterStr(m.width)
	col := listColumns(bw)
	innerW := max(1, bw-4)
	if bw < 4 {
		innerW = bw
	}
	cl := bpResolveCols(innerW, col)

	totalDown, totalUp := sessionTotals(m.rows)
	dhtNodes := 0
	downLimitStr := "Unlimited"
	upLimitStr := "Unlimited"
	portStr := "unavailable"
	if m.manager != nil {
		if d := m.manager.DHT(); d != nil {
			dhtNodes = d.NodesCount()
		}
		if v := m.manager.GlobalDownloadLimit(); v > 0 {
			downLimitStr = formatSpeed(float64(v))
		}
		if v := m.manager.GlobalUploadLimit(); v > 0 {
			upLimitStr = formatSpeed(float64(v))
		}
		portStr = peerPortStatus(m.manager)
	}

	countStr := fmt.Sprintf("%d TRANSFERS", len(m.rows))
	if len(m.rows) == 1 {
		countStr = "1 TRANSFER"
	}
	var sub, sheet string
	if bw >= 90 {
		subBudget := bw - 33 // leftW(bw-28-3) - 2 interior padding cells
		fullSub := fmt.Sprintf("AGGREGATE: DL %s  |  UL %s  |  DHT %d  |  PORT %s",
			formatSpeed(totalDown), formatSpeed(totalUp), dhtNodes, portStr)
		midSub := fmt.Sprintf("AGGREGATE: DL %s  |  UL %s  |  DHT %d",
			formatSpeed(totalDown), formatSpeed(totalUp), dhtNodes)
		compactSub := fmt.Sprintf("DL %s | UL %s | DHT %d",
			formatSpeed(totalDown), formatSpeed(totalUp), dhtNodes)
		switch {
		case dispWidth(fullSub) <= subBudget:
			sub = fullSub
		case dispWidth(midSub) <= subBudget:
			sub = midSub
		default:
			sub = compactSub
		}
		sheet = "SHEET 1 OF 2 | " + countStr
	} else {
		sub = fmt.Sprintf("DL %s | UL %s | DHT %d", formatSpeed(totalDown), formatSpeed(totalUp), dhtNodes)
		sheet = fmt.Sprintf("SHEET 1/2 | %d TX", len(m.rows))
	}

	prefix := bpTitleBlock(st, bw, g, "SAINT-01", sheet, sub, 0)
	if len(m.rows) == 0 {
		prefix += g + bpFrameLine(st, st.Muted.Render("No active torrents. Press [a] to add a torrent or magnet link."), bw, false) + "\n"
	} else {
		hdr := st.Dim.Bold(true).Render(bpHeaderRow(cl))
		prefix += g + bpFrameLine(st, hdr, bw, false) + "\n"
		prefix += g + bpRule(st, bw, "├", "─", "┤") + "\n"
	}

	// head holds the closing frame rule, telemetry strip, and warning/flash notices.
	var head strings.Builder
	head.WriteString(g + bpRule(st, bw, "┼", "─", "┼") + "\n")
	dot := st.Hairline.Render(" · ")
	limitsLine := st.Dim.Render("DHT ") + st.Muted.Render(strconv.Itoa(dhtNodes)) + dot +
		st.Dim.Render("FLOW ") + st.AccentBold.Render("↓ "+formatSpeed(totalDown)) + " " +
		st.StatusSeeding.Render("↑ "+formatSpeed(totalUp)) + dot +
		st.Dim.Render("LIM ") + st.Muted.Render("↓ "+downLimitStr+" / ↑ "+upLimitStr)
	head.WriteString(g + truncateRight(limitsLine, bw) + "\n")

	if m.startupWarn != "" {
		head.WriteString(g + st.Warn.Render(truncateRight(displayText(m.startupWarn), bw)) + "\n")
	}

	spaceActionHelp := "Pause/Resume"
	if row, ok := m.selectedRow(); ok {
		spaceActionHelp = getSpaceActionHelp(row.paused, row.completed)
	}
	if m.flash != "" {
		head.WriteString(g + st.Warn.Render(truncateRight(sanitizeText(m.flash), bw)) + "\n")
	}
	help := renderHelp(withListSequenceKey([][2]string{
		{"↑/↓", "Select"}, {"pgup/pgdn", "Page"},
		{"enter", "Details"}, {"space", spaceActionHelp}, {"o", "Open"}, {"a", "Add"},
		{"d", "Down"}, {"u", "Up"}, {"x", "Delete"}, {"X", "Delete+Files"}, {"t", "Theme"}, {"q", "Quit"},
	}, m), listHelpColumns, st, m.width)

	var sb strings.Builder
	sb.WriteString(prefix)
	if len(m.rows) > 0 {
		// Each row renders 2 lines plus 1 separator rule between adjacent rows
		// (<= 3 lines/item); a plan adds a note line.
		linesPer := 3
		if anySequenced(m.rows) {
			linesPer = 4
		}
		capacity := dashboardCapacity(m.height, prefix, head.String(), help, linesPer, len(m.rows))
		start, end := visibleSessionRange(len(m.rows), m.selectedIdx, capacity)
		for i := start; i < end; i++ {
			if i > start {
				sb.WriteString(g + bpRule(st, bw, "├", "─", "┤") + "\n")
			}
			sb.WriteString(blueprintRow(m, st, col, i == m.selectedIdx, m.rows[i]))
		}
	}
	sb.WriteString(head.String())
	sb.WriteString(help + "\n")
	return sb.String()
}

func blueprintRow(m *model, st styles, col listLayout, selected bool, row sessionRow) string {
	bw := bodyWidth(m.width)
	g := gutterStr(m.width)
	innerW := max(1, bw-4)
	if bw < 4 {
		innerW = bw
	}
	cl := bpResolveCols(innerW, col)

	sp := " "
	if selected {
		sp = bpPal.selSpace.Render(" ")
	}

	code, codeSt := bpStatusBadge(st, row.status, row.paused, selected)
	cursor := " "
	if selected {
		cursor = bpPal.selAccent.Render("►")
	}

	nameSt := st.Primary
	if selected {
		nameSt = bpPal.selBright
	} else if row.paused && !row.verification.Active || row.metadataMode {
		nameSt = st.Dim
	}

	sizeStr := formatBytes(row.totalSize)
	if row.metadataMode {
		sizeStr = "—"
	}
	pctStr := fmt.Sprintf("%.1f%%", row.percent)
	if row.verification.Active {
		if row.verification.Queued {
			pctStr = "—"
		} else {
			pctStr = fmt.Sprintf("%.1f%%", row.checkingPercent())
		}
	} else if row.metadataMode {
		pctStr = "0.0%"
	}

	speedStr := row.speedText()
	activePulse := row.status == "Downloading" || (row.verification.Active && !row.verification.Queued)
	var spdSt lipgloss.Style
	switch {
	case activePulse:
		spdSt = speedStyle(st, true).Bold(true)
		if selected {
			spdSt = spdSt.Background(bpPal.selBg)
		}
	case row.status == "Seeding":
		if selected {
			spdSt = bpPal.selSeeding
		} else {
			spdSt = st.StatusSeeding
		}
	case row.status == "Error" || row.status == "Paused after crash":
		if selected {
			spdSt = bpPal.selError
		} else {
			spdSt = st.StatusError
		}
	default:
		if selected {
			spdSt = bpPal.selDim
		} else {
			spdSt = st.Dim
		}
	}

	sizeSt, doneSt, etaSt := st.Muted, st.Primary, st.Muted
	if selected {
		sizeSt, doneSt, etaSt = bpPal.selMuted, bpPal.selBright, bpPal.selMuted
	}

	var line1 strings.Builder
	if cl.showCode {
		line1.WriteString(cursor + codeSt.Render(code) + sp)
	}
	line1.WriteString(nameSt.Render(bpPadRight(row.name, cl.nameW)))
	if cl.showSize {
		line1.WriteString(sp + sizeSt.Render(bpPadLeft(sizeStr, cl.sizeW)))
	}
	if cl.showDone {
		line1.WriteString(sp + doneSt.Render(bpPadLeft(pctStr, cl.doneW)))
	}
	if cl.showEta {
		line1.WriteString(sp + etaSt.Render(bpPadLeft(row.eta, cl.etaW)))
	}
	if cl.showSpd {
		line1.WriteString(sp + spdSt.Render(bpPadLeft(speedStr, cl.speedW)))
	}

	// Line 2: dimension-tick progress bar or verification/redline callout.
	line2 := bpRowSubline(st, cl, innerW, selected, row, speedStr, spdSt)

	var out strings.Builder
	out.WriteString(g + bpFrameLine(st, line1.String(), bw, selected) + "\n")
	out.WriteString(g + bpFrameLine(st, line2, bw, selected) + "\n")
	if note := sequenceRowNote(st, row.seq, innerW-2); note != "" {
		out.WriteString(g + bpFrameLine(st, "  "+note, bw, selected) + "\n")
	}
	return out.String()
}

func bpRowSubline(st styles, cl bpColLayout, innerW int, selected bool, row sessionRow, speedStr string, spdSt lipgloss.Style) string {
	indent := ""
	avail := innerW
	if cl.showCode && innerW > cl.codeW+6 {
		if selected {
			indent = bpPal.selSpace.Render(strings.Repeat(" ", cl.codeW+1))
		} else {
			indent = strings.Repeat(" ", cl.codeW+1)
		}
		avail = innerW - (cl.codeW + 1)
	}

	trackSt := st.Track
	mutedSt := st.Muted
	dimSt := st.Dim
	errSt := st.StatusError
	accSt := st.AccentBold
	metaSt := st.StatusMetadata
	sp := " "
	if selected {
		trackSt = bpPal.selBorder
		mutedSt = bpPal.selMuted
		dimSt = bpPal.selDim
		errSt = bpPal.selError
		accSt = bpPal.selAccent
		metaSt = bpPal.selMetadata
		sp = bpPal.selSpace.Render(" ")
	}

	// Error redline takes precedence over regular progress bar so faults are unmistakable.
	if row.lastErrText != "" {
		tag := "└─ REDLINE: "
		return indent + errSt.Render(tag) + errSt.Render(truncateRight(row.lastErrText, max(1, avail-dispWidth(tag))))
	}

	// Verification / queued callout keeps explicit CHECKING / QUEUED status visible.
	if row.verification.Active {
		if row.verification.Queued {
			tag := "└─ QUEUED: "
			return indent + metaSt.Render(tag) + mutedSt.Render(truncateRight(row.checkingText(), max(1, avail-dispWidth(tag))))
		}
		tag := "CHECKING · "
		note := row.checkingText()
		barW := 18
		if avail >= barW+dispWidth(tag)+18 {
			bar := bpDimBar(row.checkingPercent(), barW, accSt, trackSt)
			noteW := avail - barW - 2 - dispWidth(tag)
			return indent + bar + sp + sp + accSt.Render(tag) + mutedSt.Render(truncateRight(note, max(1, noteW)))
		}
		return indent + accSt.Render("└─ "+tag) + mutedSt.Render(truncateRight(note, max(1, avail-dispWidth("└─ "+tag))))
	}

	pct := row.percent
	fillSt := bpBarFillStyle(st, row, selected)

	// Build a concise right-side annotation next to the dimension bar when room permits.
	var suffix string
	switch {
	case cl.foldSpeed:
		suffix = spdSt.Render(truncateRight(speedStr, max(1, avail/2)))
	case row.metadataMode:
		suffix = metaSt.Render("FETCHING INFO")
	case selected && avail >= 52:
		suffix = mutedSt.Render(fmt.Sprintf("↑ %s · UP %s · [↵] SPEC", formatSpeed(row.uploadSpeed), formatBytes(row.uploadedBytes)))
	case row.status == "Seeding" && avail >= 42:
		suffix = dimSt.Render(fmt.Sprintf("UP %s · RATIO %s", formatBytes(row.uploadedBytes), monoRatio(row)))
	case row.status == "Downloading" && row.uploadSpeed > 0 && avail >= 42:
		suffix = dimSt.Render(fmt.Sprintf("↑ %s · UP %s", formatSpeed(row.uploadSpeed), formatBytes(row.uploadedBytes)))
	}

	if suffix != "" {
		sufW := dispWidth(suffix)
		barW := avail - sufW - 2
		if barW >= 8 {
			var bar string
			if row.metadataMode {
				bar = bpDimBar(0, barW, fillSt, trackSt)
			} else {
				bar = bpDimBar(pct, barW, fillSt, trackSt)
			}
			return indent + bar + sp + sp + suffix
		}
	}

	if row.metadataMode {
		return indent + bpDimBar(0, avail, fillSt, trackSt)
	}
	return indent + bpDimBar(pct, avail, fillSt, trackSt)
}

func renderDetailsBlueprint(m *model) string {
	st := m.theme.styles
	bw := bodyWidth(m.width)
	g := gutterStr(m.width)

	d := m.detailData()
	if !d.valid {
		return g + st.Bold.Render("SAINT-TORRENT") + "\n"
	}
	row := d.row
	active := d.peers
	bdr := st.Hairline
	innerW := max(1, bw-4)
	if bw < 4 {
		innerW = bw
	}

	portStr := "unavailable"
	if m.manager != nil {
		portStr = peerPortStatus(m.manager)
	}
	code, codeSt := bpStatusBadge(st, row.status, row.paused, false)
	statusLabel, _ := statusLabelStyle(st, row.status)
	downloadedBytes := int64(row.percent / 100.0 * float64(row.totalSize))
	volStr := formatBytes(downloadedBytes) + " / " + formatBytes(row.totalSize)
	if row.metadataMode {
		volStr = "unknown (fetching metadata)"
	}

	pct := row.percent
	pctLabel := "COMPLETE"
	if row.verification.Active {
		pctLabel = "VERIFIED"
		if !row.verification.Queued {
			pct = row.checkingPercent()
		}
	}

	var sb strings.Builder

	// Engineering title block + spec sheet (two-column when both sides fit cleanly,
	// sizing the right column from measured content so ETA/FLOW/PEERS don't clip).
	rightState := " " + st.Dim.Render("STATE  ") + codeSt.Render(code+" "+statusLabel) + "  " + st.Dim.Render("ETA ") + st.Bold.Render(row.eta)
	rightFlow := " " + st.Dim.Render("FLOW   ") + st.AccentBold.Render("↓ "+formatSpeed(row.downloadSpeed)) + "   " + st.StatusSeeding.Render("↑ "+formatSpeed(row.uploadSpeed))
	rightSwarm := " " + st.Dim.Render("SWARM  ") + st.Primary.Render(fmt.Sprintf("%d S · %d L · %d C", d.seeders, d.leechers, d.completed))
	rightPeers := " " + st.Dim.Render("PEERS  ") + st.Primary.Render(fmt.Sprintf("%d LINKED (%d INT / %d SLOTS)", len(active), d.uploadPeers.Interested, d.uploadPeers.Unchoked))
	rightPct := " " + st.Dim.Render(pctLabel+"  ") + st.Muted.Render(fmt.Sprintf("%.1f%%", pct))

	rightNeed := max(dispWidth(rightState), max(dispWidth(rightFlow), max(dispWidth(rightSwarm), max(dispWidth(rightPeers), dispWidth(rightPct))))) + 1
	specRightW := max(rightNeed, bw-56-3)
	specLeftW := bw - specRightW - 3

	if bw >= 90 && specLeftW >= 42 {
		sb.WriteString(bpTitleBlock(st, bw, g, "SAINT-01D", "SHEET 2 OF 2 | PIECE GRID", "TARGET: "+row.name, specLeftW))

		rowPair := func(l, r string) string {
			if dispWidth(l) > specLeftW {
				l = truncateRight(l, specLeftW)
			}
			if dispWidth(r) > specRightW {
				r = truncateRight(r, specRightW)
			}
			lp := max(0, specLeftW-dispWidth(l))
			rp := max(0, specRightW-dispWidth(r))
			return g + bdr.Render("│") + l + strings.Repeat(" ", lp) + bdr.Render("│") + r + strings.Repeat(" ", rp) + bdr.Render("│") + "\n"
		}

		sb.WriteString(rowPair(
			" "+st.Dim.Render("FILE   ")+st.Bold.Render(truncateRight(row.name, max(1, specLeftW-9))),
			rightState,
		))
		sb.WriteString(rowPair(
			" "+st.Dim.Render("SHA1   ")+st.Muted.Render(truncateRight(row.infoHashHex, max(1, specLeftW-9))),
			rightFlow,
		))
		sb.WriteString(rowPair(
			" "+st.Dim.Render("VOLUME ")+st.Primary.Render(volStr)+"  "+st.Dim.Render("UP "+formatBytes(row.uploadedBytes)+" (R "+monoRatio(row)+")"),
			rightSwarm,
		))
		sb.WriteString(rowPair(
			" "+st.Dim.Render("PORT   ")+st.Muted.Render(portStr)+"   "+st.Dim.Render("SPARK ")+monoSparkline(m.speedHistory[row.infoHashHex], st),
			rightPeers,
		))
		barW := max(5, specLeftW-16)
		sb.WriteString(rowPair(
			" "+bpDimBar(pct, barW, bpBarFillStyle(st, row, false), st.Track)+" "+st.AccentBold.Render(fmt.Sprintf("%5.1f%%", pct)),
			rightPct,
		))
		sb.WriteString(g + bdr.Render("├"+strings.Repeat("─", specLeftW)+"┴"+strings.Repeat("─", specRightW)+"┤") + "\n")
	} else {
		sb.WriteString(bpTitleBlock(st, bw, g, "SAINT-01D", "SHEET 2/2 | PIECE GRID", "TARGET: "+row.name, 0))
		sb.WriteString(g + bpFrameLine(st,
			st.Dim.Render("FILE  ")+st.Bold.Render(truncateRight(row.name, max(1, innerW-18)))+"  "+codeSt.Render(code),
			bw, false) + "\n")
		sb.WriteString(g + bpFrameLine(st,
			st.Dim.Render("SHA1  ")+st.Muted.Render(truncateRight(row.infoHashHex, max(1, innerW-6))),
			bw, false) + "\n")
		sb.WriteString(g + bpFrameLine(st,
			st.Dim.Render("VOL   ")+st.Primary.Render(volStr)+
				st.Dim.Render("  FLOW ")+st.AccentBold.Render("↓ "+formatSpeed(row.downloadSpeed))+" "+
				st.StatusSeeding.Render("↑ "+formatSpeed(row.uploadSpeed))+
				st.Dim.Render("  ETA ")+st.Bold.Render(row.eta),
			bw, false) + "\n")
		sb.WriteString(g + bpFrameLine(st,
			st.Dim.Render("SWARM ")+st.Primary.Render(fmt.Sprintf("%dS·%dL·%dC", d.seeders, d.leechers, d.completed))+
				st.Dim.Render("  PEERS ")+st.Primary.Render(fmt.Sprintf("%d (%d/%d)", len(active), d.uploadPeers.Interested, d.uploadPeers.Unchoked))+
				st.Dim.Render("  PORT ")+st.Muted.Render(portStr),
			bw, false) + "\n")
		pctStr := fmt.Sprintf(" %5.1f%%", pct)
		barW := max(1, innerW-dispWidth(pctStr))
		sb.WriteString(g + bpFrameLine(st,
			bpDimBar(pct, barW, bpBarFillStyle(st, row, false), st.Track)+st.AccentBold.Render(pctStr),
			bw, false) + "\n")
		sb.WriteString(g + bpRule(st, bw, "├", "─", "┤") + "\n")
	}

	if row.verification.Active {
		sb.WriteString(g + bpFrameLine(st,
			st.AccentBold.Render("CALLOUT: ")+st.Muted.Render(truncateRight(row.checkingText(), max(1, innerW-9))),
			bw, false) + "\n")
		sb.WriteString(g + bpRule(st, bw, "├", "─", "┤") + "\n")
	}
	if row.lastErrText != "" {
		sb.WriteString(g + bpFrameLine(st,
			st.StatusError.Render("REDLINE: ")+st.StatusError.Render(truncateRight(row.lastErrText, max(1, innerW-9))),
			bw, false) + "\n")
		sb.WriteString(g + bpRule(st, bw, "├", "─", "┤") + "\n")
	}

	// SEQUENCE // episode batches
	if title, lines := sequenceDetailLines(st, d.seq, innerW); title != "" {
		sb.WriteString(g + bpFrameLine(st, title, bw, false) + "\n")
		for _, l := range lines {
			sb.WriteString(g + bpFrameLine(st, l, bw, false) + "\n")
		}
		sb.WriteString(g + bpRule(st, bw, "├", "─", "┤") + "\n")
	}

	// SEC A-A // ACTIVE PEER SCHEMATIC (rendered before the piece matrix so peers
	// remain immediately visible on the first screen even for large torrents).
	sb.WriteString(bpRenderPeersSection(st, row, active, bw, g))

	// SEC B-B // HEX-OFFSET PIECE MATRIX
	if !row.metadataMode {
		sb.WriteString(g + bpRule(st, bw, "├", "─", "┤") + "\n")
		sb.WriteString(bpRenderPieceMatrix(st, d.pieceStates, bw, g))
	}
	sb.WriteString(g + bpRule(st, bw, "┼", "─", "┼") + "\n")

	spaceActionHelp := getSpaceActionHelp(row.paused, row.completed)
	if m.flash != "" {
		sb.WriteString(g + st.Warn.Render(truncateRight(sanitizeText(m.flash), bw)) + "\n")
	}
	sb.WriteString(renderHelp(withSequenceKeys([][2]string{
		{"↑/↓", "Scroll"}, {"pgup/pgdn", "Page"},
		{"esc", "Back"}, {"space", spaceActionHelp}, {"f", "Files"}, {"o", "Open"},
		{"x", "Delete"}, {"X", "Delete+Files"}, {"t", "Theme"}, {"q", "Quit"},
	}, d), helpColumns, st, m.width))
	sb.WriteString("\n")
	return sb.String()
}

// bpRenderPieceMatrix draws SEC B-B with hex-offset row labels (0x00, 0x20, …),
// 8-piece column dividers, and per-row completion counts. Consecutive identical
// states inside each 8-piece bank are batched into a single Render call and row
// framing uses the exact known row width so large torrents avoid per-row ANSI
// width re-measurement.
func bpRenderPieceMatrix(st styles, pieces []downloader.PieceState, bw int, g string) string {
	var sb strings.Builder
	innerW := max(1, bw-4)
	if bw < 4 {
		innerW = bw
	}

	var have, dl, pend int
	for _, ps := range pieces {
		switch ps {
		case downloader.PieceCompleted:
			have++
		case downloader.PieceDownloading:
			dl++
		default:
			pend++
		}
	}

	hdrLeft := st.AccentBold.Render(fmt.Sprintf("SEC B-B // PIECE MATRIX [%d PIECES]", len(pieces)))
	hdrRight := st.Primary.Render(fmt.Sprintf("▓ %d HAVE  ", have)) +
		st.AccentBold.Render(fmt.Sprintf("◆ %d DL  ", dl)) +
		st.Dim.Render(fmt.Sprintf("· %d PEND", pend))
	if dispWidth(hdrLeft)+dispWidth(hdrRight)+1 <= innerW {
		sb.WriteString(g + bpFrameLine(st, spread(hdrLeft, hdrRight, innerW), bw, false) + "\n")
	} else {
		sb.WriteString(g + bpFrameLine(st, hdrLeft, bw, false) + "\n")
	}

	if len(pieces) == 0 {
		sb.WriteString(g + bpFrameLine(st, st.Muted.Render("No piece map available."), bw, false) + "\n")
		return sb.String()
	}

	wall := st.Hairline.Render("│")
	rowPrefix := g + wall + " "

	// Narrow fallback: write directly with known cell width so tiny terminals
	// never overflow and skip per-row ANSI width scans.
	if innerW < 59 {
		perRow := max(1, innerW)
		if bw >= 4 {
			for start := 0; start < len(pieces); start += perRow {
				end := min(len(pieces), start+perRow)
				sb.WriteString(rowPrefix)
				sb.WriteString(bpBatchPieceRun(st, pieces[start:end], false))
				if rem := innerW - (end - start); rem > 0 {
					sb.WriteString(strings.Repeat(" ", rem))
				}
				sb.WriteString(" " + wall + "\n")
			}
		} else {
			sb.WriteString(renderPieceMap(st, pieces, perRow, g, "▓", "◆", "·") + "\n")
		}
		return sb.String()
	}

	spaced := innerW >= 87
	rowVisW := 59
	if spaced {
		rowVisW = 87
	}
	rightSuffix := strings.Repeat(" ", max(0, innerW-rowVisW)) + " " + wall + "\n"

	hexFmt := "0x%02X   "
	if len(pieces) > 0xFFFF {
		hexFmt = "0x%05X"
	} else if len(pieces) > 0xFF {
		hexFmt = "0x%04X "
	}

	if spaced {
		ruler := st.Dim.Render("OFFSET  │ +00             │ +08             │ +10             │ +18             │ ROW")
		sb.WriteString(g + bpFrameLine(st, ruler, bw, false) + "\n")
	} else {
		ruler := st.Dim.Render("OFFSET  │ +00      │ +08      │ +10      │ +18      │ ROW")
		sb.WriteString(g + bpFrameLine(st, ruler, bw, false) + "\n")
	}

	sepPipe := st.Hairline.Render(" │ ")
	openPipe := st.Hairline.Render("│ ")
	for rowStart := 0; rowStart < len(pieces); rowStart += 32 {
		rowEnd := min(len(pieces), rowStart+32)
		sb.WriteString(rowPrefix)
		offsetStr := fmt.Sprintf(hexFmt, rowStart)
		if len(offsetStr) > 7 {
			offsetStr = offsetStr[:7]
		}
		sb.WriteString(st.Accent.Render(offsetStr) + " ")
		sb.WriteString(openPipe)

		rowHave := 0
		for i := rowStart; i < rowEnd; i++ {
			if pieces[i] == downloader.PieceCompleted {
				rowHave++
			}
		}

		for bank := 0; bank < 4; bank++ {
			if bank > 0 {
				sb.WriteString(sepPipe)
			}
			bStart := rowStart + bank*8
			bEnd := min(rowEnd, bStart+8)
			if bStart < bEnd {
				sb.WriteString(bpBatchPieceRun(st, pieces[bStart:bEnd], spaced))
			}
			// Pad any short final bank so the right column border aligns.
			present := max(0, bEnd-bStart)
			missing := 8 - present
			if missing > 0 {
				if spaced {
					padCells := missing * 2
					if present == 0 {
						padCells-- // 8 spaced cells = 15 wide, not 16
					}
					sb.WriteString(strings.Repeat(" ", padCells))
				} else {
					sb.WriteString(strings.Repeat(" ", missing))
				}
			}
		}

		sb.WriteString(sepPipe)
		sb.WriteString(st.Muted.Render(fmt.Sprintf("%2d/%2d", rowHave, rowEnd-rowStart)))
		sb.WriteString(rightSuffix)
	}
	return sb.String()
}

// bpBatchPieceRun renders a slice of piece states by batching maximal runs of
// identical states into one Render call per run. When spaced is true, a single
// space separates adjacent glyphs (leaving no trailing space).
func bpBatchPieceRun(st styles, states []downloader.PieceState, spaced bool) string {
	var b strings.Builder
	i := 0
	for i < len(states) {
		var glyph string
		var render func(...string) string
		switch states[i] {
		case downloader.PieceCompleted:
			glyph, render = "▓", st.PieceHave.Render
		case downloader.PieceDownloading:
			glyph, render = "◆", st.PieceDownloading.Render
		default:
			glyph, render = "·", st.PiecePending.Render
		}
		j := i + 1
		for j < len(states) && states[j] == states[i] {
			j++
		}
		n := j - i
		if !spaced {
			b.WriteString(render(strings.Repeat(glyph, n)))
		} else {
			if i > 0 {
				b.WriteByte(' ')
			}
			var run strings.Builder
			for k := 0; k < n; k++ {
				if k > 0 {
					run.WriteByte(' ')
				}
				run.WriteString(glyph)
			}
			b.WriteString(render(run.String()))
		}
		i = j
	}
	return b.String()
}

func bpRenderPeersSection(st styles, row sessionRow, active []downloader.PeerState, bw int, g string) string {
	var sb strings.Builder
	innerW := max(1, bw-4)
	if bw < 4 {
		innerW = bw
	}

	hdrLeft := st.AccentBold.Render("SEC A-A // ACTIVE PEER SCHEMATIC")
	hdrRight := st.Dim.Render(fmt.Sprintf("%d ACTIVE LINKS", len(active)))
	if dispWidth(hdrLeft)+dispWidth(hdrRight)+1 <= innerW {
		sb.WriteString(g + bpFrameLine(st, spread(hdrLeft, hdrRight, innerW), bw, false) + "\n")
	} else {
		sb.WriteString(g + bpFrameLine(st, hdrLeft, bw, false) + "\n")
	}

	if len(active) == 0 {
		msg := "No connected peers. Searching via DHT/Tracker…"
		if row.paused && row.completed {
			msg = "Session is stopped."
		} else if row.paused {
			msg = "Session is paused."
		}
		sb.WriteString(g + bpFrameLine(st, st.Muted.Render(msg), bw, false) + "\n")
		return sb.String()
	}

	sep := st.Hairline.Render(" │ ")
	hdrSt := st.Dim.Bold(true)

	switch {
	case innerW >= 88:
		epW, linkW, upStW, dlW, ulW := 23, 10, 19, 13, 12
		// Give any remaining slack to ENDPOINT so IPv6 addresses fit cleanly.
		used := epW + linkW + upStW + dlW + ulW + 12 // four " │ " separators
		if innerW > used {
			epW += innerW - used
		}
		sb.WriteString(g + bpFrameLine(st,
			hdrSt.Render(bpPadRight("ENDPOINT", epW))+sep+
				hdrSt.Render(bpPadRight("LINK", linkW))+sep+
				hdrSt.Render(bpPadRight("UPLINK STATE", upStW))+sep+
				hdrSt.Render(bpPadLeft("DOWNLINK", dlW))+sep+
				hdrSt.Render(bpPadLeft("UPLINK", ulW)),
			bw, false) + "\n")
		for _, p := range active {
			addr := fmt.Sprintf("%s:%d", p.IP, p.Port)
			linkStr, linkSt := "ALLOW", st.Primary
			if p.Choked {
				linkStr, linkSt = "CHOKED", st.Dim
			}
			upState := "not interested"
			if p.Interested {
				if p.AmChoking {
					upState = "wants / we choke"
				} else {
					upState = "wants / upload open"
				}
			}
			addrSt := st.Primary
			if p.Choked {
				addrSt = st.Dim
			}
			dlSt := st.AccentBold
			if p.DownloadSpeed <= 0 {
				dlSt = st.Dim
			}
			ulSt := st.StatusSeeding
			if p.UploadSpeed <= 0 {
				ulSt = st.Dim
			}
			sb.WriteString(g + bpFrameLine(st,
				addrSt.Render(bpPadRight(addr, epW))+sep+
					linkSt.Render(bpPadRight(linkStr, linkW))+sep+
					st.Muted.Render(bpPadRight(upState, upStW))+sep+
					dlSt.Render(bpPadLeft("↓ "+formatSpeed(p.DownloadSpeed), dlW))+sep+
					ulSt.Render(bpPadLeft("↑ "+formatSpeed(p.UploadSpeed), ulW)),
				bw, false) + "\n")
		}
	case innerW >= 54:
		dlW, ulW, linkW := 12, 11, 6
		epW := max(10, innerW-dlW-ulW-linkW-9)
		sb.WriteString(g + bpFrameLine(st,
			hdrSt.Render(bpPadRight("ENDPOINT", epW))+sep+
				hdrSt.Render(bpPadRight("LINK", linkW))+sep+
				hdrSt.Render(bpPadLeft("DOWN", dlW))+sep+
				hdrSt.Render(bpPadLeft("UP", ulW)),
			bw, false) + "\n")
		for _, p := range active {
			addr := fmt.Sprintf("%s:%d", p.IP, p.Port)
			linkStr, linkSt := "ALLOW", st.Primary
			if p.Choked {
				linkStr, linkSt = "CHOKE", st.Dim
			}
			dlSt := st.AccentBold
			if p.DownloadSpeed <= 0 {
				dlSt = st.Dim
			}
			ulSt := st.StatusSeeding
			if p.UploadSpeed <= 0 {
				ulSt = st.Dim
			}
			sb.WriteString(g + bpFrameLine(st,
				linkSt.Render(bpPadRight(addr, epW))+sep+
					linkSt.Render(bpPadRight(linkStr, linkW))+sep+
					dlSt.Render(bpPadLeft("↓ "+formatSpeed(p.DownloadSpeed), dlW))+sep+
					ulSt.Render(bpPadLeft("↑ "+formatSpeed(p.UploadSpeed), ulW)),
				bw, false) + "\n")
		}
	default:
		for _, p := range active {
			line := fmt.Sprintf("%s:%d ↓%s ↑%s", p.IP, p.Port, formatSpeed(p.DownloadSpeed), formatSpeed(p.UploadSpeed))
			sb.WriteString(g + bpFrameLine(st, st.Muted.Render(truncateRight(line, innerW)), bw, false) + "\n")
		}
	}
	return sb.String()
}
