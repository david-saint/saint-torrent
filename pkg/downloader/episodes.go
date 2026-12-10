package downloader

import (
	"fmt"
	"path"
	"regexp"
	"sort"
	"strconv"
	"strings"

	"sainttorrent/pkg/torrent"
)

// Season detection for episode batches: which payload files of a torrent are
// episodes, in what order, which subtitles follow them, and which extras a
// plan leaves out.

var videoExts = map[string]bool{
	".mkv": true, ".mp4": true, ".m4v": true, ".avi": true, ".mov": true, ".wmv": true,
	".ts": true, ".m2ts": true, ".webm": true, ".flv": true, ".mpg": true, ".mpeg": true,
	".ogv": true, ".3gp": true, ".rmvb": true, ".divx": true,
}

var subtitleExts = map[string]bool{
	".srt": true, ".ass": true, ".ssa": true, ".sub": true, ".idx": true, ".vtt": true,
	".sup": true, ".smi": true,
}

// junkExts are release clutter a plan leaves out.
var junkExts = map[string]bool{
	".nfo": true, ".txt": true, ".url": true, ".exe": true, ".lnk": true, ".sfv": true,
	".md5": true, ".html": true, ".htm": true, ".website": true,
}

var (
	reSxxEyy   = regexp.MustCompile(`(?i)(?:^|[^a-z0-9])s(\d{1,2})[ ._-]?e(\d{1,3})(?:[^0-9]|$)`)
	reNxNN     = regexp.MustCompile(`(?i)(?:^|[^a-z0-9])(\d{1,2})x(\d{2,3})(?:[^0-9]|$)`)
	reEpisode  = regexp.MustCompile(`(?i)(?:^|[^a-z0-9])(?:episode|ep)[ ._-]?(\d{1,3})(?:[^0-9]|$)`)
	reEyy      = regexp.MustCompile(`(?i)(?:^|[^a-z0-9])e(\d{2,3})(?:[^0-9]|$)`)
	reSample   = regexp.MustCompile(`(?i)(?:^|[^a-z0-9])sample(?:[^a-z0-9]|$)`)
	reSeasonNo = regexp.MustCompile(`(?i)(?:^|[^a-z0-9])(?:season[ ._-]?|s)(\d{1,2})(?:[^0-9]|$)`)
)

// episodeKey is a parsed season/episode tag. season is 0 when unknown.
type episodeKey struct {
	season, episode int
	ok              bool
}

func parseEpisodeTag(name string) episodeKey {
	if m := reSxxEyy.FindStringSubmatch(name); m != nil {
		s, _ := strconv.Atoi(m[1])
		e, _ := strconv.Atoi(m[2])
		return episodeKey{s, e, true}
	}
	if m := reNxNN.FindStringSubmatch(name); m != nil {
		s, _ := strconv.Atoi(m[1])
		e, _ := strconv.Atoi(m[2])
		return episodeKey{s, e, true}
	}
	if m := reEpisode.FindStringSubmatch(name); m != nil {
		e, _ := strconv.Atoi(m[1])
		return episodeKey{0, e, true}
	}
	if m := reEyy.FindStringSubmatch(name); m != nil {
		e, _ := strconv.Atoi(m[1])
		return episodeKey{0, e, true}
	}
	return episodeKey{}
}

// fileEpisodeKey parses the file's own name first, then its folders from the
// innermost out (subtitle packs often sit in a folder named after the
// episode). A season found only in a folder name ("Season 2") fills in a
// missing season.
func fileEpisodeKey(p []string) episodeKey {
	if len(p) == 0 {
		return episodeKey{}
	}
	key := parseEpisodeTag(stripExt(p[len(p)-1]))
	for i := len(p) - 2; i >= 0 && !key.ok; i-- {
		key = parseEpisodeTag(p[i])
	}
	if key.ok && key.season == 0 {
		for i := len(p) - 2; i >= 0; i-- {
			if m := reSeasonNo.FindStringSubmatch(p[i]); m != nil {
				key.season, _ = strconv.Atoi(m[1])
				break
			}
		}
	}
	return key
}

func stripExt(name string) string {
	return strings.TrimSuffix(name, path.Ext(name))
}

func lowerExt(name string) string {
	return strings.ToLower(path.Ext(name))
}

// naturalLess orders strings with digit runs compared by value, so "Part 2"
// sorts before "Part 10".
func naturalLess(a, b string) bool {
	a, b = strings.ToLower(a), strings.ToLower(b)
	for a != "" && b != "" {
		ad, bd := isDigit(a[0]), isDigit(b[0])
		if ad && bd {
			na, ra := leadingDigits(a)
			nb, rb := leadingDigits(b)
			ta, tb := strings.TrimLeft(na, "0"), strings.TrimLeft(nb, "0")
			if len(ta) != len(tb) {
				return len(ta) < len(tb)
			}
			if ta != tb {
				return ta < tb
			}
			a, b = ra, rb
			continue
		}
		if a[0] != b[0] {
			return a[0] < b[0]
		}
		a, b = a[1:], b[1:]
	}
	return len(a) < len(b)
}

func isDigit(c byte) bool { return c >= '0' && c <= '9' }

func leadingDigits(s string) (digits, rest string) {
	i := 0
	for i < len(s) && isDigit(s[i]) {
		i++
	}
	return s[:i], s[i:]
}

// DetectEpisodes looks for a season in a torrent's file list. It returns a plan
// (batch size DefaultSequenceBatchSize, pausing after each batch) whose
// episodes are the torrent's video files in episode order, each with the
// subtitles that name the same episode, and whose Excluded list holds samples
// and release clutter. ok is false when fewer than two episodes are found.
// Files of any other kind are neither planned nor excluded.
func DetectEpisodes(files []torrent.File) (plan *SequencePlan, ok bool) {
	type video struct {
		file int
		key  episodeKey
		name string
	}
	var videos []video
	var subs []int
	var excluded []int
	for i, f := range files {
		if f.Pad || len(f.Path) == 0 {
			continue
		}
		name := f.Path[len(f.Path)-1]
		ext := lowerExt(name)
		joined := strings.Join(f.Path, "/")
		switch {
		case videoExts[ext]:
			if reSample.MatchString(joined) {
				excluded = append(excluded, i)
				continue
			}
			videos = append(videos, video{file: i, key: fileEpisodeKey(f.Path), name: joined})
		case subtitleExts[ext]:
			subs = append(subs, i)
		case junkExts[ext]:
			excluded = append(excluded, i)
		}
	}
	if len(videos) < 2 {
		return nil, false
	}

	// Tagged episodes in (season, episode) order, then untagged videos in
	// natural name order.
	sort.SliceStable(videos, func(i, j int) bool {
		a, b := videos[i], videos[j]
		if a.key.ok != b.key.ok {
			return a.key.ok
		}
		if a.key.ok {
			if a.key.season != b.key.season {
				return a.key.season < b.key.season
			}
			if a.key.episode != b.key.episode {
				return a.key.episode < b.key.episode
			}
		}
		return naturalLess(a.name, b.name)
	})

	seasons := map[int]bool{}
	for _, v := range videos {
		if v.key.ok {
			seasons[v.key.season] = true
		}
	}
	plan = &SequencePlan{BatchSize: DefaultSequenceBatchSize, PauseAfterBatch: true}
	byKey := map[episodeKey]int{} // key -> index in plan.Episodes
	byStem := map[string]int{}
	for i, v := range videos {
		label := fmt.Sprintf("#%d", i+1)
		if v.key.ok {
			if len(seasons) > 1 && v.key.season > 0 {
				label = fmt.Sprintf("S%02dE%02d", v.key.season, v.key.episode)
			} else {
				label = fmt.Sprintf("E%02d", v.key.episode)
			}
			if _, dup := byKey[v.key]; !dup {
				byKey[v.key] = i
			}
		}
		byStem[strings.ToLower(stripExt(v.name))] = i
		plan.Episodes = append(plan.Episodes, SequenceEpisode{File: v.file, Label: label})
	}

	// A subtitle follows the episode its tag or its name points at; one that
	// points nowhere stays an ordinary file.
	for _, s := range subs {
		p := files[s].Path
		target := -1
		if key := fileEpisodeKey(p); key.ok {
			if idx, found := byKey[key]; found {
				target = idx
			} else if key.season == 0 && len(seasons) == 1 {
				for k, idx := range byKey {
					if k.episode == key.episode {
						target = idx
						break
					}
				}
			}
		}
		if target < 0 {
			// The longest matching video name wins, so "E1.en" is not
			// taken for "E10.en".
			stem := strings.ToLower(stripExt(strings.Join(p, "/")))
			best := -1
			for vstem, idx := range byStem {
				if strings.HasPrefix(stem, vstem) && len(vstem) > best {
					target, best = idx, len(vstem)
				}
			}
		}
		if target >= 0 {
			plan.Episodes[target].Companions = append(plan.Episodes[target].Companions, s)
		}
	}
	plan.Excluded = excluded
	return plan, true
}

var (
	reSeasonPack = regexp.MustCompile(`(?i)(?:^|[^a-z0-9])(?:s\d{1,2}|season[ ._-]?\d{1,2})(?:[ ._-]?-[ ._-]?s?\d{1,2})?(?:[^a-z0-9]|$)`)
	reWholeShow  = regexp.MustCompile(`(?i)(?:^|[^a-z0-9])(?:complete[ ._-](?:series|season|collection)|seasons?[ ._-]\d{1,2}[ ._-]*(?:-|to|&)[ ._-]*\d{1,2})(?:[^a-z0-9]|$)`)
)

// LooksLikeSeasonName guesses from a torrent's name alone (a magnet link's
// display name, before its file list is known) whether it holds a season:
// "Show S01 1080p", "Show Season 2", "Show S01-S03", "Show Complete Series".
// A single episode ("Show S01E05") is not one.
func LooksLikeSeasonName(name string) bool {
	if parseEpisodeTag(name).ok && reSxxEyy.MatchString(name) {
		return false
	}
	return reSeasonPack.MatchString(name) || reWholeShow.MatchString(name)
}
