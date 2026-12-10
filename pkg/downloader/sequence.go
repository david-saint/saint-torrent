package downloader

import (
	"errors"
	"fmt"
)

// Episode batches: a sequence plan downloads chosen files (episodes) of a
// multi-file torrent in order, a batch at a time, by driving file priorities.
//
// Within the plan's window (every episode up to the end of the current batch,
// or all of them when the plan does not pause between batches) the first
// incomplete episode is PriorityHigh, the next one PriorityNormal and the rest
// PriorityLow, so the current episode gets the swarm first and the others only
// take peers it cannot use. Episodes past the window are PrioritySkip. When the
// window is complete the torrent simply has nothing left it wants, so it seeds
// what it has until SequenceNextBatch opens the next batch.
//
// Advancing costs nothing on the piece-completion path beyond a compare: the
// session keeps a cursor on the lowest piece of the current episode not known
// to be complete, moves it only when that very piece completes, and recomputes
// the plan (an O(window pieces) scan) once the cursor runs off the episode's
// end. Any mass change of piece state (resume, verification, repair) recomputes
// the plan from scratch, so a stale cursor can only cause an early recompute,
// which re-derives the right answer.

// DefaultSequenceBatchSize is the batch size a plan without one uses.
const DefaultSequenceBatchSize = 3

// SequenceEpisode is one entry of a sequence plan: a payload file and the small
// files (subtitles) that follow it.
type SequenceEpisode struct {
	File       int    `json:"file"`
	Companions []int  `json:"companions,omitempty"`
	Label      string `json:"label,omitempty"` // short display tag, e.g. "E02" or "S02E01"
}

// SequencePlan is a torrent's episode plan. Episodes are in download order.
type SequencePlan struct {
	Episodes []SequenceEpisode `json:"episodes"`
	// BatchSize is how many episodes each batch holds.
	BatchSize int `json:"batch_size"`
	// PauseAfterBatch stops wanting new episodes at the end of each batch until
	// SequenceNextBatch. False downloads every episode in order without stops.
	PauseAfterBatch bool `json:"pause_after_batch"`
	// BatchStart is the index in Episodes of the current batch's first episode.
	BatchStart int `json:"batch_start"`
	// PlayCursor is the index of the next episode "play" opens.
	PlayCursor int `json:"play_cursor,omitempty"`
	// Excluded lists payload files the plan left out (samples, extras), so the
	// planner can show them again when the plan is edited.
	Excluded []int `json:"excluded,omitempty"`
}

// Clone returns a deep copy of p (nil for nil).
func (p *SequencePlan) Clone() *SequencePlan {
	if p == nil {
		return nil
	}
	c := *p
	c.Episodes = make([]SequenceEpisode, len(p.Episodes))
	for i, ep := range p.Episodes {
		c.Episodes[i] = ep
		c.Episodes[i].Companions = append([]int(nil), ep.Companions...)
	}
	c.Excluded = append([]int(nil), p.Excluded...)
	return &c
}

func (p *SequencePlan) batchSize() int {
	if p.BatchSize < 1 {
		return DefaultSequenceBatchSize
	}
	return p.BatchSize
}

// windowEnd is the index one past the last episode the plan currently wants.
func (p *SequencePlan) windowEnd() int {
	n := len(p.Episodes)
	if !p.PauseAfterBatch {
		return n
	}
	return min(n, p.BatchStart+p.batchSize())
}

// batchNumbers returns the 1-based number of the current batch and the number
// of batches, counting the current one and those still ahead of it.
func (p *SequencePlan) batchNumbers() (index, count int) {
	size := p.batchSize()
	index = p.BatchStart/size + 1
	rest := len(p.Episodes) - p.windowEnd()
	return index, index + (rest+size-1)/size
}

// ErrSequenceNoMetadata reports a plan given to a torrent whose file list is not
// known yet.
var ErrSequenceNoMetadata = errors.New("the torrent's file list is not known yet")

// validate checks p against a torrent with the given files and normalizes it
// (batch size, batch start, play cursor). It reports the first problem found.
func (p *SequencePlan) validate(numFiles int, isPad func(int) bool) error {
	if len(p.Episodes) == 0 {
		return errors.New("sequence plan has no episodes")
	}
	seen := make(map[int]bool, len(p.Episodes))
	check := func(f int) error {
		if f < 0 || f >= numFiles {
			return fmt.Errorf("sequence plan names file %d of %d", f, numFiles)
		}
		if isPad(f) {
			return fmt.Errorf("sequence plan names pad file %d", f)
		}
		if seen[f] {
			return fmt.Errorf("sequence plan names file %d twice", f)
		}
		seen[f] = true
		return nil
	}
	for _, ep := range p.Episodes {
		if err := check(ep.File); err != nil {
			return err
		}
		for _, c := range ep.Companions {
			if err := check(c); err != nil {
				return err
			}
		}
	}
	excluded := p.Excluded[:0]
	for _, f := range p.Excluded {
		if f >= 0 && f < numFiles && !seen[f] && !isPad(f) {
			excluded = append(excluded, f)
		}
	}
	p.Excluded = excluded
	if p.BatchSize < 1 {
		p.BatchSize = DefaultSequenceBatchSize
	}
	p.BatchStart = max(0, min(p.BatchStart, len(p.Episodes)-1))
	p.PlayCursor = max(0, min(p.PlayCursor, len(p.Episodes)))
	return nil
}

// sequenceState is what applySequenceLocked derived from the plan and the
// piece states. focus is -1 when no wanted episode is incomplete.
type sequenceState struct {
	focus      int   // index in Episodes of the episode being downloaded first
	next       int   // index of the episode after it that is downloading too, or -1
	ready      int   // complete episodes in the window
	windowEnd  int   // one past the last wanted episode
	focusLast  int64 // last piece of the focus episode's file
	scan       int64 // lowest piece of the focus file not known to be complete
	windowDone bool
}

// filePieceRangeLocked returns the first and last piece overlapping file f, and
// false for an empty file. Caller holds s.mu.
func (s *Session) filePieceRangeLocked(f int) (first, last int64, ok bool) {
	if s.Torrent == nil || f < 0 || f >= len(s.Torrent.Files) {
		return 0, 0, false
	}
	length := s.Torrent.Files[f].Length
	pieceLen := s.Torrent.PieceLength
	if length <= 0 || pieceLen <= 0 {
		return 0, 0, false
	}
	start := s.fileStartOffsetLocked(f)
	first = start / pieceLen
	last = (start + length - 1) / pieceLen
	if n := int64(len(s.PieceStates)); last >= n {
		last = n - 1
	}
	return first, last, first <= last
}

// fileProgressLocked counts the complete pieces of file f. An empty file is
// complete. Caller holds s.mu.
func (s *Session) fileProgressLocked(f int) (done, total int64) {
	first, last, ok := s.filePieceRangeLocked(f)
	if !ok {
		return 0, 0
	}
	for i := first; i <= last; i++ {
		if s.PieceStates[i] == PieceCompleted {
			done++
		}
	}
	return done, last - first + 1
}

// firstIncompletePieceLocked returns the lowest piece of file f that is not
// complete, or past its last piece when the file is complete. Caller holds s.mu.
func (s *Session) firstIncompletePieceLocked(f int) (piece, last int64) {
	first, last, ok := s.filePieceRangeLocked(f)
	if !ok {
		return 0, -1
	}
	for piece = first; piece <= last && s.PieceStates[piece] == PieceCompleted; piece++ {
	}
	return piece, last
}

// sequenceReadyLocked reports whether the plan can be applied: metadata, piece
// states and priorities are all in place. Caller holds s.mu.
func (s *Session) sequenceReadyLocked() bool {
	return s.sequence != nil && !s.metadataMode && s.Torrent != nil &&
		len(s.PieceStates) > 0 && len(s.filePriorities) == len(s.Torrent.Files)
}

// applySequenceLocked recomputes the plan's state from the piece states and
// installs the priorities it implies. It returns whether any file priority
// changed. Caller holds s.mu for writing.
func (s *Session) applySequenceLocked() bool {
	s.seq = sequenceState{focus: -1, next: -1}
	if !s.sequenceReadyLocked() {
		return false
	}
	s.ensureFileStartOffsetsLocked()
	p := s.sequence
	end := p.windowEnd()
	prios := make([]FilePriority, len(s.filePriorities))
	copy(prios, s.filePriorities)
	st := sequenceState{focus: -1, next: -1, windowEnd: end}
	for i, ep := range p.Episodes {
		var prio FilePriority
		switch {
		case i >= end:
			prio = PrioritySkip
		default:
			piece, last := s.firstIncompletePieceLocked(ep.File)
			switch {
			case piece > last:
				prio = PriorityNormal
				st.ready++
			case st.focus < 0:
				prio = PriorityHigh
				st.focus, st.scan, st.focusLast = i, piece, last
			case st.next < 0:
				prio = PriorityNormal
				st.next = i
			default:
				prio = PriorityLow
			}
		}
		prios[ep.File] = prio
		for _, c := range ep.Companions {
			// Subtitles are tiny: fetch them with their episode, ahead of
			// later episodes.
			if prio == PrioritySkip {
				prios[c] = PrioritySkip
			} else {
				prios[c] = max(prio, PriorityNormal)
			}
		}
	}
	st.windowDone = st.focus < 0
	s.seq = st
	return s.applyFilePrioritiesLocked(prios)
}

// sequencePieceCompletedLocked advances the plan when piece idx completed the
// current episode. It returns whether the plan's state changed (so the caller
// can notify OnStateChange once s.mu is released). Caller holds s.mu for
// writing; idx is already PieceCompleted.
func (s *Session) sequencePieceCompletedLocked(idx int64) bool {
	if s.sequence == nil || s.seq.focus < 0 || idx != s.seq.scan {
		return false
	}
	n := int64(len(s.PieceStates))
	for s.seq.scan <= s.seq.focusLast && s.seq.scan < n && s.PieceStates[s.seq.scan] == PieceCompleted {
		s.seq.scan++
	}
	if s.seq.scan <= s.seq.focusLast {
		return false
	}
	s.applySequenceLocked()
	return true
}

// installSequenceLocked validates plan against the torrent's files and makes
// it the torrent's plan: files it leaves out are skipped and its episodes'
// priorities applied. A plan without episodes stands for "detect them": the
// episodes DetectEpisodes finds, with plan's batch settings. It returns an
// error, and installs nothing, when the plan does not fit or no season is
// found. Caller holds s.mu for writing and owns plan.
func (s *Session) installSequenceLocked(plan *SequencePlan) error {
	if s.metadataMode || s.Torrent == nil || len(s.filePriorities) == 0 {
		return ErrSequenceNoMetadata
	}
	if len(plan.Episodes) == 0 {
		detected, ok := DetectEpisodes(s.Torrent.Files)
		if !ok {
			return errNoSeason
		}
		if plan.BatchSize > 0 {
			detected.BatchSize = plan.BatchSize
		}
		detected.PauseAfterBatch = plan.PauseAfterBatch
		plan = detected
	}
	if err := plan.validate(len(s.Torrent.Files), s.isPadFileLocked); err != nil {
		return err
	}
	s.sequence = plan
	if len(plan.Excluded) > 0 {
		prios := make([]FilePriority, len(s.filePriorities))
		copy(prios, s.filePriorities)
		for _, f := range plan.Excluded {
			prios[f] = PrioritySkip
		}
		s.applyFilePrioritiesNoRebuild(prios)
	}
	if !s.applySequenceLocked() {
		// applySequenceLocked rebuilt nothing, but the excluded files above
		// may have changed.
		s.onFilePriorityChangedLocked()
	}
	return nil
}

// errNoSeason reports that a torrent's files hold no season to plan.
var errNoSeason = errors.New("no episodes found in this torrent")

// installPendingSequenceLocked applies a plan given before the torrent's
// metadata arrived (restored, or PlanEpisodesWhenKnown). It runs before the
// first piece is picked, so no unplanned episode is requested. A plan that
// does not fit is dropped and the torrent downloads as usual. Caller holds
// s.mu for writing.
func (s *Session) installPendingSequenceLocked() {
	if s.pendingSequence == nil || s.Torrent == nil {
		return
	}
	plan := s.pendingSequence
	s.pendingSequence = nil
	_ = s.installSequenceLocked(plan)
}

// SetSequence installs plan as the torrent's episode plan, replacing any
// other; nil removes the plan and wants every episode it named again. Files
// the plan leaves out (plan.Excluded) are set to PrioritySkip. The session
// keeps its own copy of plan.
func (s *Session) SetSequence(plan *SequencePlan) error {
	s.mu.Lock()
	if plan == nil {
		old := s.sequence
		s.sequence, s.pendingSequence = nil, nil
		s.seq = sequenceState{focus: -1, next: -1}
		if old != nil && len(s.filePriorities) > 0 {
			prios := make([]FilePriority, len(s.filePriorities))
			copy(prios, s.filePriorities)
			for _, ep := range old.Episodes {
				prios[ep.File] = PriorityNormal
				for _, c := range ep.Companions {
					prios[c] = PriorityNormal
				}
			}
			s.applyFilePrioritiesLocked(prios)
		}
		s.mu.Unlock()
		s.notifyStateChange()
		return nil
	}
	if len(plan.Episodes) == 0 {
		s.mu.Unlock()
		return errors.New("sequence plan has no episodes")
	}
	err := s.installSequenceLocked(plan.Clone())
	s.mu.Unlock()
	if err != nil {
		return err
	}
	s.notifyStateChange()
	return nil
}

// PlanEpisodesWhenKnown plans the torrent's episodes, batchSize at a time,
// as soon as its file list is known: now if it is, else when a magnet's
// metadata arrives, before any episode is requested. A torrent whose files
// turn out not to be a season downloads as usual. It reports whether a plan
// was installed now (false while waiting for metadata or when no season is
// found).
func (s *Session) PlanEpisodesWhenKnown(batchSize int, pauseAfterBatch bool) bool {
	plan := &SequencePlan{BatchSize: batchSize, PauseAfterBatch: pauseAfterBatch}
	s.mu.Lock()
	if s.metadataMode || s.Torrent == nil || len(s.filePriorities) == 0 {
		s.pendingSequence = plan
		s.mu.Unlock()
		s.notifyStateChange()
		return false
	}
	err := s.installSequenceLocked(plan)
	s.mu.Unlock()
	if err != nil {
		return false
	}
	s.notifyStateChange()
	return true
}

// PendingEpisodePlan reports whether the torrent will plan its episodes once
// its file list arrives.
func (s *Session) PendingEpisodePlan() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.pendingSequence != nil && s.sequence == nil
}

// restoreSequence installs a persisted plan without notifying OnStateChange:
// the plan is what was saved. A torrent still fetching metadata keeps it
// pending until the file list arrives.
func (s *Session) restoreSequence(plan *SequencePlan) {
	if plan == nil {
		return
	}
	plan = plan.Clone()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.metadataMode || s.Torrent == nil || len(s.filePriorities) == 0 {
		s.pendingSequence = plan
		return
	}
	_ = s.installSequenceLocked(plan)
}

// recomputeSequenceLocked re-derives the plan's state after piece states
// changed wholesale (resume, verification, repair). Caller holds s.mu for
// writing.
func (s *Session) recomputeSequenceLocked() bool {
	if s.sequence == nil {
		return false
	}
	return s.applySequenceLocked()
}

func (s *Session) notifyStateChange() {
	s.mu.RLock()
	fn := s.OnStateChange
	s.mu.RUnlock()
	if fn != nil {
		fn()
	}
}

// Sequence returns a copy of the torrent's episode plan, or nil.
func (s *Session) Sequence() *SequencePlan {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.sequence != nil {
		return s.sequence.Clone()
	}
	return s.pendingSequence.Clone()
}

// mutateSequence applies fn to the live plan and re-applies it. It reports
// false when there is no plan or fn changed nothing.
func (s *Session) mutateSequence(fn func(p *SequencePlan) bool) bool {
	s.mu.Lock()
	if s.sequence == nil || !fn(s.sequence) {
		s.mu.Unlock()
		return false
	}
	s.applySequenceLocked()
	s.mu.Unlock()
	s.notifyStateChange()
	return true
}

// SequenceNextBatch opens the next batch of a plan that pauses between
// batches. It works whether or not the current batch is done (episodes of the
// current batch keep downloading first). It reports false when there is no
// plan, the plan does not pause, or no episode is left.
func (s *Session) SequenceNextBatch() bool {
	return s.mutateSequence(func(p *SequencePlan) bool {
		end := p.windowEnd()
		if !p.PauseAfterBatch || end >= len(p.Episodes) {
			return false
		}
		p.BatchStart = end
		return true
	})
}

// SetSequencePauseAfterBatch switches the plan between pausing after each
// batch and downloading every episode in order.
func (s *Session) SetSequencePauseAfterBatch(pause bool) bool {
	return s.mutateSequence(func(p *SequencePlan) bool {
		if p.PauseAfterBatch == pause {
			return false
		}
		p.PauseAfterBatch = pause
		return true
	})
}

// SetSequencePlayCursor records the index of the next episode to play.
func (s *Session) SetSequencePlayCursor(i int) bool {
	return s.mutateSequence(func(p *SequencePlan) bool {
		i = max(0, min(i, len(p.Episodes)))
		if p.PlayCursor == i {
			return false
		}
		p.PlayCursor = i
		return true
	})
}

// SequenceSummary is the O(1) part of a plan's state, carried in every
// SessionSnapshot.
type SequenceSummary struct {
	Active          bool
	Pending         bool // a plan waits for the torrent's file list
	Episodes        int
	Focus           int    // index of the episode downloading first, -1 if none
	FocusLabel      string // its label
	Ready           int    // complete episodes wanted so far
	BatchStart      int
	WindowEnd       int // one past the last wanted episode
	BatchSize       int
	BatchIndex      int // 1-based number of the current batch
	BatchCount      int
	PauseAfterBatch bool
	WindowDone      bool   // every wanted episode is complete
	Finished        bool   // every episode of the plan is complete
	FirstLabel      string // label of the current batch's first episode
	LastLabel       string // label of the current batch's last episode
	NextFirstLabel  string // label of the next batch's first episode, "" if none
	NextLastLabel   string // label of the next batch's last episode
}

// sequenceSummaryLocked builds the summary from the cached state. Caller holds
// s.mu.
func (s *Session) sequenceSummaryLocked() SequenceSummary {
	p := s.sequence
	if p == nil || len(p.Episodes) == 0 {
		return SequenceSummary{Focus: -1, Pending: s.pendingSequence != nil}
	}
	end := p.windowEnd()
	idx, count := p.batchNumbers()
	sum := SequenceSummary{
		Active:          true,
		Episodes:        len(p.Episodes),
		Focus:           s.seq.focus,
		Ready:           s.seq.ready,
		BatchStart:      p.BatchStart,
		WindowEnd:       end,
		BatchSize:       p.batchSize(),
		BatchIndex:      idx,
		BatchCount:      count,
		PauseAfterBatch: p.PauseAfterBatch,
		WindowDone:      s.seq.windowDone && s.sequenceReadyLocked(),
		FirstLabel:      p.Episodes[p.BatchStart].Label,
		LastLabel:       p.Episodes[max(p.BatchStart, end-1)].Label,
	}
	if !p.PauseAfterBatch {
		sum.FirstLabel = p.Episodes[0].Label
	}
	if s.seq.focus >= 0 && s.seq.focus < len(p.Episodes) {
		sum.FocusLabel = p.Episodes[s.seq.focus].Label
	}
	sum.Finished = sum.WindowDone && end >= len(p.Episodes)
	if end < len(p.Episodes) {
		sum.NextFirstLabel = p.Episodes[end].Label
		sum.NextLastLabel = p.Episodes[min(len(p.Episodes), end+p.batchSize())-1].Label
	}
	return sum
}

// SequenceEpisodeStatus is one episode in a SequenceStatus.
type SequenceEpisodeStatus struct {
	File     int
	Label    string
	Path     []string // the file's path inside the torrent
	Length   int64
	Progress float64 // 0..1, by pieces
	Done     bool
	Wanted   bool // inside the current window
}

// SequenceStatus is a plan's full state with per-episode progress.
type SequenceStatus struct {
	SequenceSummary
	Next       int // index of the second downloading episode, -1 if none
	PlayCursor int
	Items      []SequenceEpisodeStatus
}

// SequenceStatus returns the plan's state with per-episode progress. It scans
// the pieces of every planned episode, so call it for one torrent at a time
// (the detail view), not for every row.
func (s *Session) SequenceStatus() SequenceStatus {
	s.mu.RLock()
	defer s.mu.RUnlock()
	st := SequenceStatus{SequenceSummary: s.sequenceSummaryLocked(), Next: -1}
	p := s.sequence
	if p == nil || !s.sequenceReadyLocked() {
		return st
	}
	st.Next = s.seq.next
	st.PlayCursor = p.PlayCursor
	end := p.windowEnd()
	st.Items = make([]SequenceEpisodeStatus, len(p.Episodes))
	for i, ep := range p.Episodes {
		item := SequenceEpisodeStatus{File: ep.File, Label: ep.Label, Wanted: i < end}
		if ep.File < len(s.Torrent.Files) {
			f := s.Torrent.Files[ep.File]
			item.Path, item.Length = f.Path, f.Length
		}
		done, total := s.fileProgressLocked(ep.File)
		if total == 0 {
			item.Progress, item.Done = 1, true
		} else {
			item.Progress = float64(done) / float64(total)
			item.Done = done == total
		}
		st.Items[i] = item
	}
	return st
}
