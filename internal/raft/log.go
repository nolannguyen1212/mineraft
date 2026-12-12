package raft

import "errors"

var ErrLogIndexGap = errors.New("log index is not contiguous")

type LogEntry struct {
	index int64
	term  int64
}

var sentinelEntry = LogEntry{
	index: 0,
	term:  0,
}

type RaftLog struct {
	entries []LogEntry
}

func NewRaftLog() *RaftLog {
	return &RaftLog{
		entries: []LogEntry{sentinelEntry},
	}
}

func (r *RaftLog) Append(entry LogEntry) error {
	if entry.index != r.Last().index+1 {
		return ErrLogIndexGap
	}
	r.entries = append(r.entries, entry)
	return nil
}

func (r *RaftLog) Get(index int64) (LogEntry, bool) {
	if index < 0 || index >= int64(len(r.entries)) {
		return LogEntry{}, false
	}
	return r.entries[index], true
}

func (r *RaftLog) Last() LogEntry {
	return r.entries[len(r.entries)-1]
}

func (r *RaftLog) IsUpToDate(lastTerm, lastIndex int64) bool {
	last := r.Last()

	if lastTerm != last.term {
		return lastTerm > last.term
	}
	return lastIndex >= last.index
}
