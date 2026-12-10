package main

import (
	"fmt"
	"math"
	"strconv"
	"strings"

	"github.com/charmbracelet/lipgloss"
	"sainttorrent/pkg/downloader"
)

// view_sumi.go renders the "Kyoto Sumi-e" theme: warm sumi ink and washi ivory
// tones, quiet Ma whitespace, a persimmon hanko [聖] seal, a left calligraphy
// spine (┃ selected, ▏ idle), whisper dotted progress lines (───●····), and a
// serene diamond piece map (◆ / ◇ / ·).

const (
	sumiInkBg       = "#191715" // deep sumi ink (used only as fg on persimmon hanko badges)
	sumiWashiFg     = "#E6DFD3" // warm washi ivory
	sumiPaperBright = "#F2ECE1" // bright warm paper (selected emphasis)
	sumiPersimmon   = "#C95B3C" // persimmon hanko seal accent
	sumiVermilion   = "#D47252" // warm vermilion (active download)
	sumiMoss        = "#8FA876" // Kyoto moss green (seeding / completed pieces)
	sumiStone       = "#8A8277" // weathered stone (muted metadata)
	sumiPausedTone  = "#787066" // cool stone (paused / quiet help)
	sumiAsh         = "#4A453F" // dark ash (pending dots / subtle spine)
	sumiHairline    = "#302C28" // sumi hairline divider
	sumiSelectWash  = "#231F1C" // subtle warm ink wash for selected rows
	sumiGold        = "#B59D73" // aged washi gold (metadata / checking / warn)
	sumiCinnabar    = "#D94E3B" // cinnabar red (errors)
)

// sumiStyles fills the complete semantic style set for the Kyoto Sumi-e theme
// so both primary views and shared secondary views share one cohesive palette.
func sumiStyles() styles {
	c := func(hex string) lipgloss.Color { return lipgloss.Color(hex) }
	fg := func(hex string) lipgloss.Style { return lipgloss.NewStyle().Foreground(c(hex)) }
	hankoBadge := lipgloss.NewStyle().Bold(true).Foreground(c(sumiInkBg)).Background(c(sumiPersimmon))

	return styles{
		Title:     hankoBadge.MarginBottom(1),
		Header:    fg(sumiVermilion).Bold(true),
		Help:      fg(sumiPausedTone),
		Subtle:    fg(sumiStone),
		Info:      fg(sumiMoss),
		Warn:      fg(sumiGold),
		Error:     fg(sumiCinnabar).Bold(true),
		Card:      lipgloss.NewStyle().Border(lipgloss.RoundedBorder()).BorderForeground(c(sumiAsh)).Padding(1).MarginBottom(1),
		PeersCard: lipgloss.NewStyle().Border(lipgloss.RoundedBorder()).BorderForeground(c(sumiStone)).Padding(1).MarginBottom(1),

		SelectedRow: lipgloss.NewStyle().Background(c(sumiSelectWash)).Foreground(c(sumiPaperBright)).Bold(true),
		NormalRow:   fg(sumiWashiFg),

		StatusDownloading: fg(sumiVermilion).Bold(true),
		StatusSeeding:     fg(sumiMoss),
		StatusPaused:      fg(sumiPausedTone),
		StatusMetadata:    fg(sumiGold).Italic(true),
		StatusError:       fg(sumiCinnabar).Bold(true),

		PriorityNormal: fg(sumiStone),
		PriorityHigh:   hankoBadge,
		PrioritySkip:   fg(sumiAsh),

		Dim:              fg(sumiPausedTone),
		Faint:            fg(sumiAsh),
		Muted:            fg(sumiStone),
		Primary:          fg(sumiWashiFg),
		Emphasis:         fg(sumiPaperBright),
		Bold:             fg(sumiPaperBright).Bold(true),
		Accent:           fg(sumiPersimmon),
		AccentBold:       fg(sumiPersimmon).Bold(true),
		Track:            fg(sumiAsh),
		Hairline:         fg(sumiHairline),
		PieceHave:        fg(sumiMoss),
		PieceDownloading: fg(sumiPersimmon),
		PiecePending:     fg(sumiAsh),
		AccentHex:        sumiPersimmon,
	}
}

func sumiHanko(st styles) string {
	seal := lipgloss.NewStyle().
		Foreground(lipgloss.Color(sumiInkBg)).
		Background(lipgloss.Color(sumiPersimmon)).
		Bold(true).
		Render("聖")
	return st.AccentBold.Render("[") + seal + st.AccentBold.Render("]")
}

func sumiSpread(left, right string, total int) string {
	if total <= 0 {
		return ""
	}
	rw := dispWidth(right)
	if rw == 0 {
		return truncateRight(left, total)
	}
	lw := dispWidth(left)
	if lw+1+rw <= total {
		return left + strings.Repeat(" ", total-lw-rw) + right
	}
	if rw+2 <= total {
		return truncateRight(left, total-rw-1) + " " + right
	}
	return truncateRight(left, total)
}

func sumiPadLeft(s string, w int) string {
	if n := dispWidth(s); n < w {
		return strings.Repeat(" ", w-n) + s
	}
	return s
}

func sumiStatusIcon(st styles, row sessionRow) (string, lipgloss.Style) {
	if row.verification.Active {
		return "◐", st.Warn
	}
	if row.paused {
		if row.status == "Paused after crash" {
			return "×", st.StatusError
		}
		return "‖", st.StatusPaused
	}
	switch row.status {
	case "Seeding":
		return "○", st.StatusSeeding
	case "Metadata", "Fetching Metadata":
		return "◌", st.Warn
	case "Checking", "Queued":
		return "◐", st.Warn
	case "Paused", "Stopped":
		return "‖", st.StatusPaused
	case "Error", "Paused after crash":
		return "×", st.StatusError
	default:
		return "●", st.StatusDownloading
	}
}

func sumiSpineGutter(st styles, termWidth int, selected bool, row sessionRow) string {
	if effGutter(termWidth) < 2 {
		return gutterStr(termWidth)
	}
	if selected {
		return st.Accent.Render("┃") + " "
	}
	spineSt := st.Faint
	switch {
	case row.status == "Error" || row.status == "Paused after crash" || row.lastErrText != "":
		spineSt = st.StatusError
	case row.status == "Seeding":
		spineSt = st.StatusSeeding
	case row.verification.Active:
		spineSt = st.Warn
	}
	return spineSt.Render("▏") + " "
}

// sumiProgressLine renders the Kyoto whisper progress line: ───●···· (active),
// ───○···· (resting), ──────── (complete), or ········ (zero / metadata).
func sumiProgressLine(pct float64, w int, fillSt, beadSt, trackSt lipgloss.Style, active bool) string {
	if w < 1 {
		return ""
	}
	if pct <= 0 {
		return trackSt.Render(strings.Repeat("·", w))
	}
	if pct >= 100 {
		return fillSt.Render(strings.Repeat("─", w))
	}
	beadGlyph := "○"
	beadStyle := fillSt
	if active {
		beadGlyph = "●"
		beadStyle = beadSt
	}
	if w == 1 {
		return beadStyle.Render(beadGlyph)
	}
	pos := clamp(int(math.Round(pct/100.0*float64(w-1))), 0, w-1)
	var b strings.Builder
	if pos > 0 {
		b.WriteString(fillSt.Render(strings.Repeat("─", pos)))
	}
	b.WriteString(beadStyle.Render(beadGlyph))
	if rem := w - 1 - pos; rem > 0 {
		b.WriteString(trackSt.Render(strings.Repeat("·", rem)))
	}
	return b.String()
}

func sumiProgressStyles(st styles, row sessionRow) (fillSt, beadSt lipgloss.Style, active bool) {
	switch {
	case row.status == "Error" || row.status == "Paused after crash" || row.lastErrText != "":
		return st.StatusError, st.StatusError, false
	case row.verification.Active && !row.verification.Queued:
		return st.Warn, st.Warn, true
	case row.verification.Queued || row.metadataMode:
		return st.Warn, st.Muted, false
	case row.paused:
		return st.StatusPaused, st.Muted, false
	case row.status == "Seeding" || row.completed:
		return st.StatusSeeding, st.StatusSeeding, false
	default:
		return st.StatusDownloading, st.Accent, true
	}
}

func renderListSumi(m *model) string {
	st := m.theme.styles
	bw := bodyWidth(m.width)
	g := gutterStr(m.width)
	col := listColumns(bw)

	totalDown, totalUp := sessionTotals(m.rows)
	hanko := sumiHanko(st)
	wordmark := st.Bold.Render("s a i n t T o r r e n t")
	rateSep := st.Faint.Render("   ·   ")
	if bw < 76 {
		wordmark = st.Bold.Render("saintTorrent")
		rateSep = st.Faint.Render(" · ")
	}
	leftHdr := hanko + "  " + wordmark
	if bw < 24 {
		leftHdr = wordmark
	}
	rightHdr := st.StatusDownloading.Render("↓ "+formatSpeed(totalDown)) + rateSep +
		st.StatusSeeding.Render("↑ "+formatSpeed(totalUp))

	prefix := g + sumiSpread(leftHdr, rightHdr, bw) + "\n"
	prefix += dividerLine(st, m.width) + "\n"

	if len(m.rows) == 0 {
		prefix += "\n" + g + st.Muted.Render(truncateRight("No active torrents. Press [a] to add a torrent or magnet link.", bw)) + "\n\n"
	} else {
		prefix += g + st.Dim.Render(sumiHeaderRow(col)) + "\n"
		prefix += dividerLine(st, m.width) + "\n"
	}

	dhtNodes := 0
	downLimitStr := "Unlimited"
	upLimitStr := "Unlimited"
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
	}

	count := fmt.Sprintf("%d torrents", len(m.rows))
	if len(m.rows) == 1 {
		count = "1 torrent"
	}

	// head holds the always-shown footer rows; help is the clippable key list.
	var head strings.Builder
	head.WriteString(dividerLine(st, m.width) + "\n")
	var footer string
	if bw >= 72 {
		dot := st.Faint.Render("·")
		footer = st.Muted.Render(count) + "   " + dot + "   " +
			st.Dim.Render("DHT") + " " + st.Muted.Render(strconv.Itoa(dhtNodes)+" nodes") + "   " + dot + "   " +
			st.Dim.Render("Limits") + " " + st.Muted.Render("↓ "+downLimitStr+" / ↑ "+upLimitStr)
	} else {
		dot := st.Faint.Render("·")
		footer = st.Muted.Render(count) + " " + dot + " " +
			st.Dim.Render("DHT") + " " + st.Muted.Render(strconv.Itoa(dhtNodes)) + " " + dot + " " +
			st.Muted.Render("↓"+downLimitStr+"/↑"+upLimitStr)
	}
	head.WriteString(g + truncateRight(footer, bw) + "\n\n")

	if m.startupWarn != "" {
		head.WriteString(g + st.Warn.Render(truncateRight(displayText(m.startupWarn), bw)) + "\n\n")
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
		linesPer := 3
		if anySequenced(m.rows) {
			linesPer = 4 // a plan adds a note line under its row
		}
		capacity := dashboardCapacity(m.height, prefix, head.String(), help, linesPer, len(m.rows))
		start, end := visibleSessionRange(len(m.rows), m.selectedIdx, capacity)
		for i := start; i < end; i++ {
			sb.WriteString(sumiRow(m, st, col, i == m.selectedIdx, m.rows[i]))
		}
	}
	sb.WriteString(head.String())
	sb.WriteString(help + "\n")
	return sb.String()
}

func sumiHeaderRow(col listLayout) string {
	var b strings.Builder
	if col.showAct {
		b.WriteString(padTo("", col.actW) + " ")
	}
	b.WriteString(padTo("NAME", col.nameW))
	if col.showSize {
		b.WriteString(" " + padTo("SIZE", col.sizeW))
	}
	if col.showDone {
		b.WriteString(" " + padTo("DONE", col.doneW))
	}
	if col.showEta {
		b.WriteString(" " + padTo("ETA", col.etaW))
	}
	if col.showStatus {
		b.WriteString(" " + padTo("STATUS", col.statusW))
	}
	if col.showSpeed {
		b.WriteString(" " + padTo("SPEED", col.speedW))
	}
	return b.String()
}

// sumiRow renders a single torrent row in Kyoto Sumi-e style: 2 content lines
// flanked by the calligraphy spine plus 1 quiet Ma breathing line (3 lines).
func sumiRow(m *model, st styles, col listLayout, selected bool, row sessionRow) string {
	cell := func(v string, w int) string { return padTo(truncateRight(v, w), w) }

	icon, iconSt := sumiStatusIcon(st, row)
	sizeStr := formatBytes(row.totalSize)
	if row.metadataMode {
		sizeStr = "unknown"
	}
	pctStr := fmt.Sprintf("%.1f%%", row.percent)
	if row.verification.Active {
		pctStr = "—"
	}
	if row.metadataMode {
		pctStr = "0.0%"
	}
	statusLabel, statusSt := statusLabelStyle(st, row.status)
	speedStr := row.speedText()
	spdSt := speedStyle(st, row.status == "Downloading" || row.verification.Active)

	nameSt := st.Primary
	sizeSt := st.Muted
	doneSt := st.Primary
	etaSt := st.Muted
	gap := " "
	if row.paused && !row.verification.Active {
		nameSt = st.Muted
	}
	if selected {
		wash := lipgloss.Color(sumiSelectWash)
		iconSt = iconSt.Background(wash)
		nameSt = st.Bold.Background(wash)
		sizeSt = st.Muted.Background(wash)
		doneSt = st.Emphasis.Background(wash)
		etaSt = st.Muted.Background(wash)
		statusSt = statusSt.Background(wash)
		spdSt = spdSt.Background(wash)
		gap = lipgloss.NewStyle().Background(wash).Render(" ")
	}

	spine := sumiSpineGutter(st, m.width, selected, row)

	var b strings.Builder
	b.WriteString(spine)
	if col.showAct {
		b.WriteString(iconSt.Render(cell(icon, col.actW)) + gap)
	}
	b.WriteString(nameSt.Render(cell(row.name, col.nameW)))
	if col.showSize {
		b.WriteString(gap + sizeSt.Render(cell(sizeStr, col.sizeW)))
	}
	if col.showDone {
		b.WriteString(gap + doneSt.Render(cell(pctStr, col.doneW)))
	}
	if col.showEta {
		b.WriteString(gap + etaSt.Render(cell(row.eta, col.etaW)))
	}
	if col.showStatus {
		b.WriteString(gap + statusSt.Render(cell(statusLabel, col.statusW)))
	}
	if col.showSpeed {
		b.WriteString(gap + spdSt.Render(cell(speedStr, col.speedW)))
	}
	b.WriteString("\n")

	// Line 2: whisper dotted progress line + contextual secondary note.
	bw := bodyWidth(m.width)
	pct := row.percent
	if row.verification.Active {
		pct = row.checkingPercent()
	}
	if row.metadataMode {
		pct = 0
	}
	fillSt, beadSt, active := sumiProgressStyles(st, row)

	// Recompute speed style without the selected wash for Line 2.
	line2SpdSt := speedStyle(st, row.status == "Downloading" || row.verification.Active)
	suffix := sumiRowNote(st, col, row, speedStr, line2SpdSt, bw)

	meterW := bw
	noteGap := ""
	if suffix != "" {
		gapW := 2
		if bw < 40 {
			gapW = 1
		}
		sw := dispWidth(suffix)
		if bw-sw-gapW >= 1 {
			meterW = bw - sw - gapW
			noteGap = strings.Repeat(" ", gapW)
		} else {
			suffix = ""
		}
	}

	bar := sumiProgressLine(pct, meterW, fillSt, beadSt, st.Track, active)
	b.WriteString(spine + bar + noteGap + suffix + "\n")
	if note := sequenceRowNote(st, row.seq, bw); note != "" {
		b.WriteString(spine + note + "\n")
	}
	b.WriteString("\n")
	return b.String()
}

// sumiRowNote builds the concise right-hand whisper note for Line 2 of a row,
// ensuring it leaves comfortable space for the progress line.
func sumiRowNote(st styles, col listLayout, row sessionRow, speedStr string, spdSt lipgloss.Style, bw int) string {
	if bw < 16 {
		if col.foldSpeed {
			return spdSt.Render(truncateRight(speedStr, max(1, bw-2)))
		}
		return ""
	}
	const minBarW = 10
	gapW := 2
	if bw < 40 {
		gapW = 1
	}
	maxNoteW := bw - minBarW - gapW
	if maxNoteW < 4 {
		if col.foldSpeed {
			return spdSt.Render(truncateRight(speedStr, max(1, bw-2)))
		}
		return ""
	}

	var note string
	switch {
	case row.verification.Active:
		note = st.Warn.Render(truncateRight(row.checkingText(), maxNoteW))
	case row.lastErrText != "":
		note = st.Error.Render(truncateRight(row.lastErrText, maxNoteW))
	case row.metadataMode:
		note = st.Warn.Render(truncateRight("fetching metadata", maxNoteW))
	case row.status == "Seeding" || row.completed:
		txt := fmt.Sprintf("up %s · ratio %s", formatBytes(row.uploadedBytes), monoRatio(row))
		note = st.Muted.Render(truncateRight(txt, maxNoteW))
	case row.status == "Downloading":
		if row.uploadSpeed > 0 {
			txt := fmt.Sprintf("↑ %s · up %s", formatSpeed(row.uploadSpeed), formatBytes(row.uploadedBytes))
			note = st.Muted.Render(truncateRight(txt, maxNoteW))
		} else if row.uploadedBytes > 0 {
			txt := fmt.Sprintf("up %s", formatBytes(row.uploadedBytes))
			note = st.Muted.Render(truncateRight(txt, maxNoteW))
		}
	case row.uploadedBytes > 0:
		txt := fmt.Sprintf("up %s", formatBytes(row.uploadedBytes))
		note = st.Muted.Render(truncateRight(txt, maxNoteW))
	}

	if col.foldSpeed {
		spd := spdSt.Render(truncateRight(speedStr, maxNoteW))
		if note != "" && dispWidth(note)+3+dispWidth(spd) <= maxNoteW {
			return note + " " + st.Faint.Render("·") + " " + spd
		}
		return spd
	}
	return note
}

func renderDetailsSumi(m *model) string {
	st := m.theme.styles
	bw := bodyWidth(m.width)
	g := gutterStr(m.width)

	var sb strings.Builder
	d := m.detailData()
	if !d.valid {
		sb.WriteString(g + truncateRight(sumiHanko(st)+"  "+st.Bold.Render("saintTorrent"), bw) + "\n")
		return sb.String()
	}
	row := d.row
	active := d.peers
	uploadPeers := d.uploadPeers

	activeSpine := g
	idleSpine := g
	if effGutter(m.width) >= 2 {
		activeSpine = st.Accent.Render("┃") + " "
		idleSpine = st.Faint.Render("▏") + " "
	}

	// Header with persimmon hanko stamp [聖] and torrent name/hash.
	hanko := sumiHanko(st)
	back := ""
	if bw >= 32 {
		back = st.Dim.Render("esc  back")
	}
	titleLeft := hanko + "  " + st.Bold.Render(row.name)
	if bw < 20 {
		titleLeft = st.Bold.Render(row.name)
	}
	sb.WriteString(g + sumiSpread(titleLeft, back, bw) + "\n")
	if bw > 6 {
		sb.WriteString(g + "      " + st.Faint.Render(truncateRight(row.infoHashHex, bw-6)) + "\n")
	} else {
		sb.WriteString(g + st.Faint.Render(truncateRight(row.infoHashHex, bw)) + "\n")
	}
	sb.WriteString(dividerLine(st, m.width) + "\n\n")

	// Hero transfer block framed by the persimmon calligraphy spine.
	pct := row.percent
	if row.verification.Active {
		pct = row.checkingPercent()
	}
	if row.metadataMode {
		pct = 0
	}
	downloadedBytes := int64(row.percent / 100.0 * float64(row.totalSize))
	sizePart := formatBytes(downloadedBytes) + " / " + formatBytes(row.totalSize)
	if row.metadataMode {
		sizePart = "unknown size"
	}
	icon, iconSt := sumiStatusIcon(st, row)
	statusLabel, statusSt := statusLabelStyle(st, row.status)
	pctLabel := st.Bold.Render(fmt.Sprintf("%.1f%%", pct)) +
		"   " + st.Primary.Render(sizePart) +
		"   " + iconSt.Render(icon) + " " + statusSt.Render(statusLabel)
	etaRight := st.Dim.Render("eta ") + st.Emphasis.Render(row.eta)
	sb.WriteString(activeSpine + sumiSpread(pctLabel, etaRight, bw) + "\n")

	fillSt, beadSt, barActive := sumiProgressStyles(st, row)
	sb.WriteString(activeSpine + sumiProgressLine(pct, bw, fillSt, beadSt, st.Track, barActive) + "\n")

	if row.verification.Active {
		sb.WriteString(activeSpine + st.Warn.Render(truncateRight(row.checkingText(), bw)) + "\n")
	}
	if row.lastErrText != "" {
		sb.WriteString(activeSpine + st.Dim.Render("issue ") + st.Error.Render(truncateRight(row.lastErrText, max(1, bw-6))) + "\n")
	}

	var metric1, metric2 string
	if bw >= 72 {
		metric1 = st.Dim.Render("down ") + st.StatusDownloading.Render("↓ "+formatSpeed(row.downloadSpeed)) +
			"    " + st.Dim.Render("up ") + st.StatusSeeding.Render("↑ "+formatSpeed(row.uploadSpeed)) +
			"    " + st.Dim.Render("uploaded ") + st.Primary.Render(formatBytes(row.uploadedBytes)) +
			"    " + st.Dim.Render("ratio ") + st.Primary.Render(monoRatio(row))
		metric2 = st.Dim.Render("swarm ") + st.Primary.Render(fmt.Sprintf("%d seeds", d.seeders)) +
			st.Faint.Render(" · ") + st.Muted.Render(fmt.Sprintf("%d leechers", d.leechers)) +
			st.Faint.Render(" · ") + st.Muted.Render(fmt.Sprintf("%d completed", d.completed)) +
			"    " + st.Dim.Render("upload ") + st.Muted.Render(fmt.Sprintf("%d interested / %d slots", uploadPeers.Interested, uploadPeers.Unchoked))
	} else {
		metric1 = st.Dim.Render("↓ ") + st.StatusDownloading.Render(formatSpeed(row.downloadSpeed)) +
			st.Faint.Render(" · ") + st.Dim.Render("↑ ") + st.StatusSeeding.Render(formatSpeed(row.uploadSpeed)) +
			st.Faint.Render(" · ") + st.Dim.Render("up ") + st.Primary.Render(formatBytes(row.uploadedBytes)) +
			st.Faint.Render(" · ") + st.Dim.Render("ratio ") + st.Primary.Render(monoRatio(row))
		metric2 = st.Dim.Render("swarm ") + st.Primary.Render(fmt.Sprintf("%dS · %dL · %d done", d.seeders, d.leechers, d.completed)) +
			st.Faint.Render(" · ") + st.Muted.Render(fmt.Sprintf("%d int / %d slots", uploadPeers.Interested, uploadPeers.Unchoked))
	}
	sb.WriteString(activeSpine + truncateRight(metric1, bw) + "\n")
	sb.WriteString(activeSpine + truncateRight(metric2, bw) + "\n")
	if m.manager != nil {
		portLine := st.Dim.Render("port ") + st.Muted.Render(peerPortStatus(m.manager))
		sb.WriteString(activeSpine + truncateRight(portLine, bw) + "\n")
	}
	sb.WriteString("\n")

	// The episode plan, under the torrent's own block.
	if title, lines := sequenceDetailLines(st, d.seq, bw); title != "" {
		sb.WriteString(g + title + "\n")
		sb.WriteString(dividerLine(st, m.width) + "\n")
		for _, l := range lines {
			sb.WriteString(idleSpine + l + "\n")
		}
		sb.WriteString("\n")
	}

	// Serene diamond piece map (◆ / ◇ / ·).
	if !row.metadataMode {
		pieces := d.pieceStates
		var haveCnt, dlCnt, pendCnt int
		for _, ps := range pieces {
			switch ps {
			case downloader.PieceCompleted:
				haveCnt++
			case downloader.PieceDownloading:
				dlCnt++
			default:
				pendCnt++
			}
		}
		pmTitle := st.Muted.Render("pieces") + st.Faint.Render("  "+strconv.Itoa(len(pieces))+" total")
		pmLegend := st.PieceHave.Render("◆") + st.Muted.Render(fmt.Sprintf(" %d have", haveCnt)) +
			"   " + st.PieceDownloading.Render("◇") + st.Muted.Render(fmt.Sprintf(" %d active", dlCnt)) +
			"   " + st.PiecePending.Render("·") + st.Muted.Render(fmt.Sprintf(" %d pending", pendCnt))
		if bw < 68 {
			pmLegend = st.PieceHave.Render("◆") + st.Muted.Render(fmt.Sprintf("%d ", haveCnt)) +
				st.PieceDownloading.Render("◇") + st.Muted.Render(fmt.Sprintf("%d ", dlCnt)) +
				st.PiecePending.Render("·") + st.Muted.Render(strconv.Itoa(pendCnt))
		}
		sb.WriteString(g + sumiSpread(pmTitle, pmLegend, bw) + "\n")
		sb.WriteString(dividerLine(st, m.width) + "\n")
		if len(pieces) == 0 {
			sb.WriteString(idleSpine + st.Faint.Render("no pieces") + "\n")
		} else if len(pieces) <= 400 && bw >= 3 {
			sb.WriteString(sumiSpacedPieceMap(st, pieces, bw, idleSpine) + "\n")
		} else {
			sb.WriteString(renderPieceMap(st, pieces, bw, idleSpine, "◆", "◇", "·") + "\n")
		}
		sb.WriteString("\n")
	}

	// Connected peers section.
	peerHdr := st.Muted.Render("peers") + st.Faint.Render(fmt.Sprintf("  %d connected · %d unchoked", len(active), uploadPeers.Unchoked))
	sb.WriteString(g + truncateRight(peerHdr, bw) + "\n")
	sb.WriteString(dividerLine(st, m.width) + "\n")
	if len(active) == 0 {
		switch {
		case row.paused && row.completed:
			sb.WriteString(idleSpine + st.Muted.Render(truncateRight("Session is stopped.", bw)) + "\n")
		case row.paused:
			sb.WriteString(idleSpine + st.Muted.Render(truncateRight("Session is paused.", bw)) + "\n")
		default:
			sb.WriteString(idleSpine + st.Muted.Render(truncateRight("No connected peers. Searching via DHT/Tracker…", bw)) + "\n")
		}
	} else {
		for _, p := range active {
			addr := fmt.Sprintf("%s:%d", p.IP, p.Port)
			choke := "they allow"
			addrSt := st.Primary
			stateSt := st.Muted
			if p.Choked {
				choke = "they choke"
				addrSt = st.Muted
				stateSt = st.Faint
			}
			uploadState := "not interested"
			if p.Interested {
				if p.AmChoking {
					uploadState = "wants · we choke"
				} else {
					uploadState = "wants · upload open"
				}
			}
			var leftPeer, rightPeer string
			if bw >= 76 {
				leftPeer = addrSt.Render(padTo(truncateRight(addr, 22), 22)) + "  " +
					stateSt.Render(padTo(choke, 10)) + "  " +
					stateSt.Render(padTo(uploadState, 19))
				rightPeer = st.StatusDownloading.Render("↓ "+sumiPadLeft(formatSpeed(p.DownloadSpeed), 10)) + "   " +
					st.StatusSeeding.Render("↑ "+sumiPadLeft(formatSpeed(p.UploadSpeed), 10))
			} else {
				shortChoke := "allow"
				if p.Choked {
					shortChoke = "choke"
				}
				leftPeer = addrSt.Render(padTo(truncateRight(addr, 21), 21)) + " " + stateSt.Render(shortChoke)
				rightPeer = st.StatusDownloading.Render("↓ "+formatSpeed(p.DownloadSpeed)) + "  " +
					st.StatusSeeding.Render("↑ "+formatSpeed(p.UploadSpeed))
			}
			sb.WriteString(idleSpine + sumiSpread(leftPeer, rightPeer, bw) + "\n")
		}
	}
	sb.WriteString("\n")

	spaceActionHelp := getSpaceActionHelp(row.paused, row.completed)
	if m.flash != "" {
		sb.WriteString(g + st.Warn.Render(truncateRight(sanitizeText(m.flash), bw)) + "\n")
	}
	sb.WriteString(dividerLine(st, m.width) + "\n")
	sb.WriteString(renderHelp(withSequenceKeys([][2]string{
		{"↑/↓", "Scroll"}, {"pgup/pgdn", "Page"},
		{"esc", "Back"}, {"space", spaceActionHelp}, {"f", "Files"}, {"o", "Open"},
		{"x", "Delete"}, {"X", "Delete+Files"}, {"t", "Theme"}, {"q", "Quit"},
	}, d), helpColumns, st, m.width))
	sb.WriteString("\n")
	return sb.String()
}

// sumiSpacedPieceMap renders an airy, single-space-separated diamond piece grid
// (◆ / ◇ / ·) using run-batching so identical adjacent states share one Render.
func sumiSpacedPieceMap(st styles, states []downloader.PieceState, bw int, g string) string {
	perRow := max(1, (bw+1)/2)
	styleFor := func(state downloader.PieceState) (glyph string, render func(...string) string) {
		switch state {
		case downloader.PieceCompleted:
			return "◆", st.PieceHave.Render
		case downloader.PieceDownloading:
			return "◇", st.PieceDownloading.Render
		default:
			return "·", st.PiecePending.Render
		}
	}

	var pm strings.Builder
	for start := 0; start < len(states); start += perRow {
		end := min(start+perRow, len(states))
		if start > 0 {
			pm.WriteString("\n")
		}
		pm.WriteString(g)
		i := start
		for i < end {
			glyph, render := styleFor(states[i])
			j := i + 1
			for j < end && states[j] == states[i] {
				j++
			}
			var run strings.Builder
			for k := i; k < j; k++ {
				if k > start {
					run.WriteByte(' ')
				}
				run.WriteString(glyph)
			}
			pm.WriteString(render(run.String()))
			i = j
		}
	}
	return pm.String()
}
