package storage

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"

	"github.com/ndgkhoa/event-streaming-broker/internal/fsys"
	"github.com/ndgkhoa/event-streaming-broker/internal/fsys/crashfs"
)

const testDir = "/data/log"

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

func mustOpen(t *testing.T, fs fsys.FS, opts Options) *Log {
	t.Helper()
	l, err := Open(fs, testDir, opts)
	require.NoError(t, err, "open")
	t.Cleanup(func() { _ = l.Close() })
	return l
}

func appendOne(t *testing.T, l *Log, payload string) uint64 {
	t.Helper()
	base, err := l.Append(Entry{Count: 1, Timestamp: 1, Payload: []byte(payload)})
	require.NoError(t, err, "append")
	return base
}

func readAll(t *testing.T, l *Log) []Frame {
	t.Helper()
	var all []Frame
	for offset := l.Start(); offset < l.Next(); {
		frames, err := l.Read(offset, 256)
		require.NoError(t, err, "read at %d", offset)
		all = append(all, frames...)
		offset = frames[len(frames)-1].Next()
	}
	return all
}

func TestReadReturnsWhatWasAppendedAfterReopen(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "log")
	l, err := Open(fsys.Disk{}, dir, Options{SegmentBytes: 2048})
	require.NoError(t, err)
	for i := range 500 {
		appendOne(t, l, fmt.Sprintf("message-%d", i))
	}
	require.NoError(t, l.Close())

	reopened, err := Open(fsys.Disk{}, dir, Options{SegmentBytes: 2048})
	require.NoError(t, err)
	defer reopened.Close()

	frames := readAll(t, reopened)
	require.Len(t, frames, 500)
	for i, frame := range frames {
		require.Equal(t, fmt.Sprintf("message-%d", i), string(frame.Payload))
		require.Equal(t, uint64(i), frame.Base)
	}
}

func TestReadInsideBatchReturnsWholeBatch(t *testing.T) {
	l := mustOpen(t, crashfs.New(), Options{})
	_, err := l.Append(Entry{Count: 10, Payload: []byte("a")}, Entry{Count: 5, Payload: []byte("b")})
	require.NoError(t, err)

	frames, err := l.Read(12, 1)
	require.NoError(t, err)
	require.Len(t, frames, 1)
	require.Equal(t, uint64(10), frames[0].Base)
}

func TestReadFrameLargerThanRequestedBytes(t *testing.T) {
	l := mustOpen(t, crashfs.New(), Options{})
	payload := bytes.Repeat([]byte("x"), 100_000)
	_, err := l.Append(Entry{Count: 1, Payload: payload})
	require.NoError(t, err)

	frames, err := l.Read(0, 10)
	require.NoError(t, err)
	require.Len(t, frames, 1)
	require.True(t, bytes.Equal(payload, frames[0].Payload), "large frame was not returned whole")
}

func TestReadOutOfRange(t *testing.T) {
	l := mustOpen(t, crashfs.New(), Options{})
	appendOne(t, l, "a")

	frames, err := l.Read(1, 10)
	require.NoError(t, err)
	require.Empty(t, frames)

	_, err = l.Read(2, 10)
	require.ErrorIs(t, err, ErrOutOfRange)
}

func TestEveryTruncatedTailRecoversToValidPrefix(t *testing.T) {
	fs := crashfs.New()
	l := mustOpen(t, fs, Options{})
	ends := []int64{segmentHeaderSize}
	for i := range 5 {
		appendOne(t, l, fmt.Sprintf("payload-%d", i))
		ends = append(ends, l.Bytes())
	}
	require.NoError(t, l.Close())

	for size := l.Bytes(); size >= segmentHeaderSize; size-- {
		file, err := fs.Open(segmentPath(testDir, 0))
		require.NoError(t, err)
		require.NoError(t, file.Truncate(size))
		want := 0
		for want+1 < len(ends) && ends[want+1] <= size {
			want++
		}
		recovered, err := Open(fs, testDir, Options{})
		require.NoError(t, err, "size %d", size)
		require.Equal(t, uint64(want), recovered.Next(), "file cut to %d bytes", size)
		require.NoError(t, recovered.Close())
	}
}

func TestCorruptionInSealedSegmentIsReported(t *testing.T) {
	fs := crashfs.New()
	l := mustOpen(t, fs, Options{SegmentBytes: 200})
	for i := range 20 {
		appendOne(t, l, fmt.Sprintf("payload-%d", i))
	}
	require.NoError(t, l.Close())

	file, err := fs.Open(segmentPath(testDir, 0))
	require.NoError(t, err)
	_, err = file.WriteAt([]byte{0xff}, segmentHeaderSize+FrameHeaderSize+2)
	require.NoError(t, err)

	reopened := mustOpen(t, fs, Options{SegmentBytes: 200})
	_, err = reopened.Read(0, 100)
	require.ErrorIs(t, err, ErrCorrupt)
}

func TestFailedSyncDisablesLog(t *testing.T) {
	fs := crashfs.New()
	l := mustOpen(t, fs, Options{})
	appendOne(t, l, "a")

	fs.FailSync(true)
	require.ErrorIs(t, l.Sync(), crashfs.ErrInjected)

	fs.FailSync(false)
	require.ErrorIs(t, l.Sync(), ErrPoisoned, "sync after failure")
	_, err := l.Append(Entry{Count: 1})
	require.ErrorIs(t, err, ErrPoisoned, "append after failure")
}

func TestPartialWriteIsDiscardedOnReopen(t *testing.T) {
	fs := crashfs.New()
	l := mustOpen(t, fs, Options{})
	appendOne(t, l, "kept")

	fs.FailWrite(true)
	_, err := l.Append(Entry{Count: 1, Payload: []byte("torn")})
	require.ErrorIs(t, err, crashfs.ErrInjected, "append succeeded on a failing disk")
	fs.FailWrite(false)

	reopened := mustOpen(t, fs, Options{})
	require.Equal(t, uint64(1), reopened.Next())
}

func TestExportCanBeImportedElsewhere(t *testing.T) {
	source := mustOpen(t, crashfs.New(), Options{SegmentBytes: 300})
	for i := range 50 {
		appendOne(t, source, fmt.Sprintf("payload-%d", i))
	}
	require.NoError(t, source.TruncatePrefix(20))

	export, err := source.Export(40)
	require.NoError(t, err)
	raw, err := io.ReadAll(export)
	require.NoError(t, err)
	require.Len(t, raw, int(export.Size))

	next := export.Start
	for reader := bytes.NewReader(raw); reader.Len() > 0; {
		frame, err := ReadFrame(reader)
		require.NoError(t, err)
		require.Equal(t, next, frame.Base)
		next = frame.Next()
	}
	require.Equal(t, uint64(40), next)
}

func TestRetention(t *testing.T) {
	now := time.UnixMilli(1_000_000)
	build := func(t *testing.T) *Log {
		l := mustOpen(t, crashfs.New(), Options{SegmentBytes: 100})
		for i := range 10 {
			stamp := now.Add(time.Duration(i-10) * time.Minute).UnixMilli()
			_, err := l.Append(Entry{Count: 1, Timestamp: stamp, Payload: make([]byte, 50)})
			require.NoError(t, err)
		}
		return l
	}
	t.Run("by size", func(t *testing.T) {
		l := build(t)
		_, err := l.Enforce(Retention{MaxBytes: 300}, now)
		require.NoError(t, err)
		require.LessOrEqual(t, l.Bytes(), int64(300))
		require.Equal(t, uint64(10), l.Next())
	})
	t.Run("by age", func(t *testing.T) {
		l := build(t)
		_, err := l.Enforce(Retention{MaxAge: 5*time.Minute + time.Second}, now)
		require.NoError(t, err)
		require.Equal(t, uint64(5), l.Start())
	})
	t.Run("keeps active segment", func(t *testing.T) {
		l := build(t)
		_, err := l.Enforce(Retention{MaxBytes: 1}, now)
		require.NoError(t, err)
		require.Equal(t, uint64(9), l.Start())
		require.Equal(t, uint64(10), l.Next())
	})
}

func TestReadersRunDuringAppendAndRetention(t *testing.T) {
	l := mustOpen(t, crashfs.New(), Options{SegmentBytes: 1000})
	done := make(chan error, 4)
	stop := make(chan struct{})
	for range cap(done) {
		go func() {
			for {
				select {
				case <-stop:
					done <- nil
					return
				default:
				}
				start, next := l.Start(), l.Next()
				if start == next {
					continue
				}
				offset := start + rand.Uint64N(next-start)
				frames, err := l.Read(offset, 500)
				if err != nil && !errors.Is(err, ErrOutOfRange) {
					done <- err
					return
				}
				if err == nil && (len(frames) == 0 || frames[0].Base != offset) {
					done <- fmt.Errorf("read %d returned %d frames", offset, len(frames))
					return
				}
			}
		}()
	}

	for i := range 5000 {
		appendOne(t, l, fmt.Sprintf("payload-%d", i))
		if i%100 == 0 {
			_, err := l.Enforce(Retention{MaxBytes: 5000}, time.Now())
			require.NoError(t, err)
		}
	}

	close(stop)
	for range cap(done) {
		require.NoError(t, <-done)
	}
}

func FuzzReadFrame(f *testing.F) {
	f.Add(AppendFrame(nil, Frame{Base: 7, Count: 2, Timestamp: 9, Payload: []byte("seed")}))
	f.Fuzz(func(t *testing.T, data []byte) {
		frame, err := ReadFrame(bytes.NewReader(data))
		if err != nil {
			return
		}
		require.Equal(t, data[:frame.Size()], AppendFrame(nil, frame))
	})
}
