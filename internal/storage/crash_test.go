package storage

import (
	"bytes"
	"math/rand/v2"
	"testing"

	"pgregory.net/rapid"

	"github.com/stretchr/testify/require"

	"github.com/ndgkhoa/event-streaming-broker/internal/fsys/crashfs"
)

type crashModel struct {
	fs     *crashfs.FS
	log    *Log
	frames []Frame
	synced uint64
}

var crashOptions = Options{SegmentBytes: 1500}

func (m *crashModel) next() uint64 {
	if len(m.frames) == 0 {
		return 0
	}
	return m.frames[len(m.frames)-1].Next()
}

func (m *crashModel) dropFrom(offset uint64) {
	for len(m.frames) > 0 && m.frames[len(m.frames)-1].Next() > offset {
		m.frames = m.frames[:len(m.frames)-1]
	}
}

func (m *crashModel) check(t *rapid.T) {
	require.Equal(t, m.next(), m.log.Next(), "end of the log")
	for _, want := range m.frames {
		if want.Base < m.log.Start() {
			continue
		}
		frames, err := m.log.Read(want.Base, 1)
		require.NoError(t, err, "read %d", want.Base)
		got := frames[0]
		require.Equal(t, want.Base, got.Base)
		require.Equal(t, want.Count, got.Count)
		require.True(t, bytes.Equal(want.Payload, got.Payload), "offset %d holds other data than was written", want.Base)
	}
}

func TestPowerLossKeepsEverySyncedFrame(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		m := &crashModel{fs: crashfs.New()}
		var err error
		m.log, err = Open(m.fs, testDir, crashOptions)
		require.NoError(t, err)
		t.Repeat(map[string]func(*rapid.T){
			"append": func(t *rapid.T) {
				payload := rapid.SliceOfN(rapid.Byte(), 0, 900).Draw(t, "payload")
				count := rapid.Uint32Range(1, 5).Draw(t, "count")
				base, err := m.log.Append(Entry{Count: count, Payload: payload})
				require.NoError(t, err)
				m.frames = append(m.frames, Frame{Base: base, Count: count, Payload: payload})
			},
			"sync": func(t *rapid.T) {
				require.NoError(t, m.log.Sync())
				m.synced = m.next()
			},
			"truncate suffix": func(t *rapid.T) {
				if len(m.frames) == 0 {
					t.Skip()
				}
				offset := rapid.SampledFrom(m.frames).Draw(t, "frame").Base
				if offset < m.log.Start() {
					t.Skip()
				}
				require.NoError(t, m.log.TruncateSuffix(offset))
				m.dropFrom(offset)
				m.synced = min(m.synced, offset)
			},
			"truncate prefix": func(t *rapid.T) {
				if len(m.frames) == 0 {
					t.Skip()
				}
				require.NoError(t, m.log.TruncatePrefix(rapid.SampledFrom(m.frames).Draw(t, "frame").Base))
			},
			"power loss": func(t *rapid.T) {
				seed := rapid.Uint64().Draw(t, "seed")
				m.fs = m.fs.Crash(rand.New(rand.NewPCG(seed, 1)))
				m.log, err = Open(m.fs, testDir, crashOptions)
				require.NoError(t, err)
				require.GreaterOrEqual(t, m.log.Next(), m.synced, "lost synced data")
				m.dropFrom(m.log.Next())
				m.synced = m.next()
			},
			"": m.check,
		})
	})
}
