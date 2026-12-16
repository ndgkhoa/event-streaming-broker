package cluster

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"io/fs"
	"path/filepath"
	"slices"
	"strings"

	"github.com/hashicorp/raft"

	"github.com/ndgkhoa/event-streaming-broker/internal/fsys"
)

const (
	snapshotSuffix     = ".snap"
	snapshotPrefixSize = 8
	maxSnapshotMeta    = 1 << 20

	kindReference byte = 'R'
	kindFull      byte = 'F'
)

var errCorruptSnapshot = errors.New("cluster: corrupt snapshot")

type exporter func(manifest []byte) (io.Reader, int64, error)

type snapshotStore struct {
	fs     fsys.FS
	dir    string
	export exporter
}

func openSnapshotStore(filesystem fsys.FS, dir string, export exporter) (*snapshotStore, error) {
	if err := fsys.MkdirDurable(filesystem, dir); err != nil {
		return nil, err
	}
	names, err := filesystem.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	for _, name := range names {
		if !strings.HasSuffix(name, snapshotSuffix) {
			if err := filesystem.Remove(filepath.Join(dir, name)); err != nil {
				return nil, err
			}
		}
	}
	return &snapshotStore{fs: filesystem, dir: dir, export: export}, nil
}

func (s *snapshotStore) names() ([]string, error) {
	names, err := s.fs.ReadDir(s.dir)
	if err != nil {
		return nil, err
	}
	names = slices.DeleteFunc(names, func(name string) bool { return !strings.HasSuffix(name, snapshotSuffix) })
	slices.Sort(names)
	slices.Reverse(names)
	return names, nil
}

func (s *snapshotStore) List() ([]*raft.SnapshotMeta, error) {
	names, err := s.names()
	if err != nil {
		return nil, err
	}
	metas := make([]*raft.SnapshotMeta, 0, len(names))
	for _, name := range names {
		meta, body, err := s.read(strings.TrimSuffix(name, snapshotSuffix))
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if err != nil {
			return nil, err
		}
		if err := body.Close(); err != nil {
			return nil, err
		}
		metas = append(metas, meta)
	}
	return metas, nil
}

type snapshotBody struct {
	io.Reader
	io.Closer
}

func (s *snapshotStore) read(id string) (*raft.SnapshotMeta, *snapshotBody, error) {
	file, err := s.fs.Open(filepath.Join(s.dir, id+snapshotSuffix))
	if err != nil {
		return nil, nil, err
	}
	meta, position, err := readSnapshotMeta(file)
	if err != nil {
		return nil, nil, errors.Join(fmt.Errorf("snapshot %s: %w", id, err), file.Close())
	}
	return meta, &snapshotBody{Reader: io.NewSectionReader(file, position, meta.Size), Closer: file}, nil
}

func readSnapshotMeta(file fsys.File) (*raft.SnapshotMeta, int64, error) {
	var prefix [snapshotPrefixSize]byte
	if _, err := file.ReadAt(prefix[:], 0); err != nil {
		return nil, 0, err
	}
	length := binary.BigEndian.Uint32(prefix[:])
	if length > maxSnapshotMeta {
		return nil, 0, errCorruptSnapshot
	}
	encoded := make([]byte, length)
	if _, err := file.ReadAt(encoded, snapshotPrefixSize); err != nil {
		return nil, 0, err
	}
	if crc32.ChecksumIEEE(encoded) != binary.BigEndian.Uint32(prefix[4:]) {
		return nil, 0, errCorruptSnapshot
	}
	meta := &raft.SnapshotMeta{}
	if err := json.Unmarshal(encoded, meta); err != nil {
		return nil, 0, err
	}
	size, err := file.Size()
	if err != nil {
		return nil, 0, err
	}
	position := int64(snapshotPrefixSize) + int64(length)
	meta.Size = size - position
	return meta, position, nil
}

func (s *snapshotStore) Open(id string) (*raft.SnapshotMeta, io.ReadCloser, error) {
	meta, body, err := s.read(id)
	if err != nil {
		return nil, nil, err
	}
	kind, manifest, err := readKind(body)
	if err != nil {
		return nil, nil, errors.Join(err, body.Close())
	}
	prefix := strings.NewReader(string(kindFull))
	if kind == kindFull {
		body.Reader = io.MultiReader(prefix, body.Reader)
		return meta, body, nil
	}
	stream, size, err := s.export(manifest)
	if err != nil {
		return nil, nil, errors.Join(err, body.Close())
	}
	meta.Size = size + 1
	body.Reader = io.MultiReader(prefix, stream)
	return meta, body, nil
}

func readKind(body io.Reader) (byte, []byte, error) {
	var kind [1]byte
	if _, err := io.ReadFull(body, kind[:]); err != nil {
		return 0, nil, err
	}
	if kind[0] == kindFull {
		return kindFull, nil, nil
	}
	if kind[0] != kindReference {
		return 0, nil, errCorruptSnapshot
	}
	data, err := io.ReadAll(body)
	if err != nil {
		return 0, nil, err
	}
	if len(data) < crc32.Size || crc32.ChecksumIEEE(data[crc32.Size:]) != binary.BigEndian.Uint32(data) {
		return 0, nil, errCorruptSnapshot
	}
	return kindReference, data[crc32.Size:], nil
}

func writeReference(w io.Writer, manifest []byte) error {
	out := binary.BigEndian.AppendUint32([]byte{kindReference}, crc32.ChecksumIEEE(manifest))
	_, err := w.Write(append(out, manifest...))
	return err
}
