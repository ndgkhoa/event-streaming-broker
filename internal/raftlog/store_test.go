package raftlog

import (
	"fmt"
	"testing"
	"time"

	"github.com/hashicorp/raft"
	"github.com/stretchr/testify/require"

	"github.com/ndgkhoa/event-streaming-broker/internal/fsys/crashfs"
	"github.com/ndgkhoa/event-streaming-broker/internal/storage"
)

func openStore(t *testing.T) *Store {
	t.Helper()
	s, err := Open(crashfs.New(), "/data/raft", storage.Options{SegmentBytes: 300})
	require.NoError(t, err)
	t.Cleanup(func() { _ = s.Close() })
	return s
}

func fill(t *testing.T, s *Store, from, to uint64) {
	t.Helper()
	var logs []*raft.Log
	for i := from; i <= to; i++ {
		logs = append(logs, &raft.Log{Index: i, Term: 1, Data: fmt.Appendf(nil, "entry-%d", i)})
	}
	require.NoError(t, s.StoreLogs(logs))
}

func requireRange(t *testing.T, s *Store, wantFirst, wantLast uint64) {
	t.Helper()
	first, _ := s.FirstIndex()
	last, _ := s.LastIndex()
	require.Equal(t, []uint64{wantFirst, wantLast}, []uint64{first, last}, "log range")
}

func TestLogRoundTrip(t *testing.T) {
	s := openStore(t)
	want := raft.Log{
		Index: 7, Term: 3, Type: raft.LogConfiguration, Data: []byte("data"),
		Extensions: []byte("ext"), AppendedAt: time.Unix(5, 6),
	}
	require.NoError(t, s.StoreLog(&want))
	var got raft.Log
	require.NoError(t, s.GetLog(7, &got))
	require.Equal(t, want, got)
	require.ErrorIs(t, s.GetLog(8, &got), raft.ErrLogNotFound)
}

func TestDeleteRange(t *testing.T) {
	tests := []struct {
		name        string
		low, high   uint64
		first, last uint64
		next        uint64
	}{
		{"prefix", 1, 10, 11, 30, 31},
		{"suffix", 21, 30, 1, 20, 21},
		{"everything then a gap", 1, 30, 0, 0, 90},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			s := openStore(t)
			requireRange(t, s, 0, 0)
			fill(t, s, 1, 30)
			require.NoError(t, s.DeleteRange(test.low, test.high))
			requireRange(t, s, test.first, test.last)
			fill(t, s, test.next, test.next)
		})
	}
	t.Run("middle is rejected", func(t *testing.T) {
		s := openStore(t)
		fill(t, s, 1, 30)
		require.Error(t, s.DeleteRange(5, 6), "deleted from the middle")
	})
}

func TestStoreLogsRejectsGap(t *testing.T) {
	s := openStore(t)
	fill(t, s, 1, 3)
	require.Error(t, s.StoreLog(&raft.Log{Index: 5}), "accepted a gap")
}

func TestDiscardBeforeSnapshot(t *testing.T) {
	s := openStore(t)
	fill(t, s, 1, 10)
	require.NoError(t, s.DiscardBefore(8))
	requireRange(t, s, 1, 10)
	require.NoError(t, s.DiscardBefore(50))
	requireRange(t, s, 0, 0)
	fill(t, s, 51, 52)
	requireRange(t, s, 51, 52)
}
