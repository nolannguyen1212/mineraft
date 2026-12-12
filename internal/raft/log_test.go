package raft

import (
	"errors"
	"testing"
)

func newLogWithTerms(t *testing.T, terms ...int64) *RaftLog {
	t.Helper()

	log := NewRaftLog()

	for i, term := range terms {
		err := log.Append(LogEntry{
			index: int64(i + 1),
			term:  term,
		})
		if err != nil {
			t.Fatalf("append entry %d: %v", i+1, err)
		}
	}

	return log
}

func TestNewRaftLogStartsWithSentinel(t *testing.T) {
	log := NewRaftLog()

	if got := log.Last(); got != sentinelEntry {
		t.Fatalf("last = %+v, want %+v", got, sentinelEntry)
	}
}

func TestAppend(t *testing.T) {
	tests := []struct {
		name      string
		existing  []int64
		entry     LogEntry
		wantErr   error
		wantIndex int64
	}{
		{
			name:     "first entry",
			existing: nil,
			entry: LogEntry{
				index: 1,
				term:  1,
			},
			wantErr:   nil,
			wantIndex: 1,
		},
		{
			name:     "next entry",
			existing: []int64{1},
			entry: LogEntry{
				index: 2,
				term:  1,
			},
			wantErr:   nil,
			wantIndex: 2,
		},
		{
			name:     "gap on empty log",
			existing: nil,
			entry: LogEntry{
				index: 2,
				term:  1,
			},
			wantErr:   ErrLogIndexGap,
			wantIndex: 0,
		},
		{
			name:     "zero index",
			existing: nil,
			entry: LogEntry{
				index: 0,
				term:  1,
			},
			wantErr:   ErrLogIndexGap,
			wantIndex: 0,
		},
		{
			name:     "duplicate index",
			existing: []int64{1},
			entry: LogEntry{
				index: 1,
				term:  1,
			},
			wantErr:   ErrLogIndexGap,
			wantIndex: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			log := newLogWithTerms(t, tt.existing...)

			err := log.Append(tt.entry)

			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("err = %v, want %v", err, tt.wantErr)
			}
			if got := log.Last().index; got != tt.wantIndex {
				t.Fatalf("last index = %d, want %d", got, tt.wantIndex)
			}
		})
	}
}

func TestGet(t *testing.T) {
	log := newLogWithTerms(t, 1, 2)

	tests := []struct {
		name     string
		index    int64
		wantOK   bool
		wantTerm int64
	}{
		{
			name:     "negative index",
			index:    -1,
			wantOK:   false,
			wantTerm: 0,
		},
		{
			name:     "sentinel",
			index:    0,
			wantOK:   true,
			wantTerm: 0,
		},
		{
			name:     "first entry",
			index:    1,
			wantOK:   true,
			wantTerm: 1,
		},
		{
			name:     "last entry",
			index:    2,
			wantOK:   true,
			wantTerm: 2,
		},
		{
			name:     "beyond last entry",
			index:    3,
			wantOK:   false,
			wantTerm: 0,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			entry, ok := log.Get(tt.index)

			if ok != tt.wantOK {
				t.Fatalf("ok = %v, want %v", ok, tt.wantOK)
			}
			if entry.term != tt.wantTerm {
				t.Fatalf("term = %d, want %d", entry.term, tt.wantTerm)
			}
		})
	}
}

func TestUpToDate(t *testing.T) {
	tests := []struct {
		name      string
		logTerms  []int64
		lastTerm  int64
		lastIndex int64
		want      bool
	}{
		{
			name:      "both logs empty",
			logTerms:  nil,
			lastTerm:  0,
			lastIndex: 0,
			want:      true,
		},
		{
			name:      "candidate has entries and log is empty",
			logTerms:  nil,
			lastTerm:  1,
			lastIndex: 1,
			want:      true,
		},
		{
			name:      "higher last term wins over shorter log",
			logTerms:  []int64{1, 1, 2},
			lastTerm:  3,
			lastIndex: 1,
			want:      true,
		},
		{
			name:      "lower last term loses over longer log",
			logTerms:  []int64{1, 1, 2},
			lastTerm:  1,
			lastIndex: 10,
			want:      false,
		},
		{
			name:      "same term and same index",
			logTerms:  []int64{1, 1, 2},
			lastTerm:  2,
			lastIndex: 3,
			want:      true,
		},
		{
			name:      "same term and longer log",
			logTerms:  []int64{1, 1, 2},
			lastTerm:  2,
			lastIndex: 4,
			want:      true,
		},
		{
			name:      "same term and shorter log",
			logTerms:  []int64{1, 1, 2},
			lastTerm:  2,
			lastIndex: 2,
			want:      false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			log := newLogWithTerms(t, tt.logTerms...)

			if got := log.IsUpToDate(tt.lastTerm, tt.lastIndex); got != tt.want {
				t.Fatalf("IsUpToDate(%d, %d) = %v, want %v", tt.lastTerm, tt.lastIndex, got, tt.want)
			}
		})
	}
}
