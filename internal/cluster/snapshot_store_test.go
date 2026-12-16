package cluster

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"path/filepath"
	"testing"

	"github.com/hashicorp/raft"
	"github.com/stretchr/testify/require"

	"github.com/ndgkhoa/event-streaming-broker/internal/fsys"
	"github.com/ndgkhoa/event-streaming-broker/internal/fsys/crashfs"
)

const snapshotDir = "/data/snapshots"

var errInterrupted = errors.New("interrupted")

type interruptedFS struct {
	*crashfs.FS
	stepsLeft int
}

func (f *interruptedFS) step(run func() error) error {
	if f.stepsLeft == 0 {
		return errInterrupted
	}
	f.stepsLeft--
	return run()
}

func (f *interruptedFS) Rename(from, to string) error {
	return f.step(func() error { return f.FS.Rename(from, to) })
}

func (f *interruptedFS) SyncDir(path string) error {
	return f.step(func() error { return f.FS.SyncDir(path) })
}

func (f *interruptedFS) Remove(path string) error {
	return f.step(func() error { return f.FS.Remove(path) })
}

func openSnapshots(t *testing.T, filesystem fsys.FS) *snapshotStore {
	t.Helper()
	export := func(manifest []byte) (io.Reader, int64, error) {
		return bytes.NewReader(manifest), int64(len(manifest)), nil
	}
	store, err := openSnapshotStore(filesystem, snapshotDir, export)
	require.NoError(t, err)
	return store
}

func manifestOf(index uint64) string { return fmt.Sprintf("manifest-%d", index) }

func beginSnapshot(t *testing.T, store *snapshotStore, index uint64) raft.SnapshotSink {
	t.Helper()
	sink, err := store.Create(raft.SnapshotVersionMax, index, 1, raft.Configuration{}, 0, nil)
	require.NoError(t, err)
	require.NoError(t, writeReference(sink, []byte(manifestOf(index))))
	return sink
}

func readNewest(store *snapshotStore) (index uint64, content string, err error) {
	metas, err := store.List()
	if err != nil {
		return 0, "", err
	}
	if len(metas) == 0 {
		return 0, "", errors.New("no snapshot")
	}
	_, body, err := store.Open(metas[0].ID)
	if err != nil {
		return 0, "", err
	}
	defer body.Close()
	data, err := io.ReadAll(body)
	return metas[0].Index, string(data), err
}

func requireNewest(t *testing.T, store *snapshotStore, want uint64) {
	t.Helper()
	index, content, err := readNewest(store)
	require.NoError(t, err)
	require.Equal(t, want, index)
	require.Equal(t, string(kindFull)+manifestOf(want), content)
}

func requireDamageIsReported(t *testing.T, store *snapshotStore, what string, at int64) {
	t.Helper()
	_, content, err := readNewest(store)
	reported := errors.Is(err, errCorruptSnapshot) || errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF)
	require.True(t, reported, "%s %d: read %q with error %v", what, at, content, err)
}

func TestDamagedSnapshotIsReported(t *testing.T) {
	disk := crashfs.New()
	store := openSnapshots(t, disk)
	sink := beginSnapshot(t, store, 5)
	require.NoError(t, sink.Close())
	file, err := disk.Open(filepath.Join(snapshotDir, sink.ID()+snapshotSuffix))
	require.NoError(t, err)
	size, err := file.Size()
	require.NoError(t, err)

	for position := range size {
		original := make([]byte, 1)
		_, err := file.ReadAt(original, position)
		require.NoError(t, err)
		_, err = file.WriteAt([]byte{^original[0]}, position)
		require.NoError(t, err)
		requireDamageIsReported(t, store, "changed byte", position)
		_, err = file.WriteAt(original, position)
		require.NoError(t, err)
	}
	requireNewest(t, store, 5)

	for length := size - 1; length >= 0; length-- {
		require.NoError(t, file.Truncate(length))
		requireDamageIsReported(t, store, "cut to", length)
	}
}

func TestPowerLossWhileFinishingSnapshotKeepsOne(t *testing.T) {
	const stepsToFinish = 3
	for steps := range stepsToFinish + 1 {
		t.Run(fmt.Sprintf("after %d steps", steps), func(t *testing.T) {
			for seed := range uint64(200) {
				disk := crashfs.New()
				require.NoError(t, beginSnapshot(t, openSnapshots(t, disk), 1).Close())
				interrupted := &interruptedFS{FS: disk, stepsLeft: -1}
				sink := beginSnapshot(t, openSnapshots(t, interrupted), 2)
				interrupted.stepsLeft = steps

				err := sink.Close()
				recovered := openSnapshots(t, disk.Crash(rand.New(rand.NewPCG(seed, 1))))

				if steps == stepsToFinish {
					require.NoError(t, err)
					requireNewest(t, recovered, 2)
					continue
				}
				require.ErrorIs(t, err, errInterrupted)
				index, _, err := readNewest(recovered)
				require.NoError(t, err, "seed %d", seed)
				requireNewest(t, recovered, index)
			}
		})
	}
}

func TestUnfinishedSnapshotIsRemovedOnOpen(t *testing.T) {
	disk := crashfs.New()
	store := openSnapshots(t, disk)
	finished := beginSnapshot(t, store, 1)
	require.NoError(t, finished.Close())
	beginSnapshot(t, store, 2)

	reopened := openSnapshots(t, disk)

	names, err := disk.ReadDir(snapshotDir)
	require.NoError(t, err)
	require.Equal(t, []string{finished.ID() + snapshotSuffix}, names)
	requireNewest(t, reopened, 1)
}

func TestFailedSyncKeepsPreviousSnapshot(t *testing.T) {
	disk := crashfs.New()
	store := openSnapshots(t, disk)
	require.NoError(t, beginSnapshot(t, store, 1).Close())
	sink := beginSnapshot(t, store, 2)

	disk.FailSync(true)
	require.ErrorIs(t, sink.Close(), crashfs.ErrInjected)
	disk.FailSync(false)

	requireNewest(t, store, 1)
	names, err := disk.ReadDir(snapshotDir)
	require.NoError(t, err)
	require.Len(t, names, 1, "unfinished file was left behind")
}
