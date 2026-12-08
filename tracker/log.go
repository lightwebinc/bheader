package tracker

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/lightwebinc/bheader/chain"
)

// log is the best chain's headers by height: 80 bytes each, nothing else.
type log interface {
	// read fills buf with the headers from height on.
	read(height uint32, buf []byte) error
	// write replaces everything from height on with data.
	write(height uint32, data []byte) error
	// load returns every header held, a whole number of them.
	load() ([]byte, error)
	close() error
}

// memLog keeps the headers in memory, for a tracker without a directory.
type memLog struct{ b []byte }

func (m *memLog) read(height uint32, buf []byte) error {
	off := int(height) * chain.Size
	if off+len(buf) > len(m.b) {
		return io.ErrUnexpectedEOF
	}
	copy(buf, m.b[off:])
	return nil
}

func (m *memLog) write(height uint32, data []byte) error {
	m.b = append(m.b[:int(height)*chain.Size], data...)
	return nil
}

func (m *memLog) load() ([]byte, error) { return m.b, nil }
func (m *memLog) close() error          { return nil }

// fileLog is one flat file, <dir>/<network>.headers.
type fileLog struct {
	f    *os.File
	lock *os.File
	size int64
}

// ErrLocked is a directory another process is already keeping.
var ErrLocked = errors.New("tracker: the directory is in use by another process")

func openFileLog(dir, name string) (*fileLog, error) {
	if err := os.MkdirAll(dir, 0o750); err != nil {
		return nil, err
	}
	lock, err := os.OpenFile(filepath.Join(dir, name+".lock"), os.O_CREATE|os.O_RDWR, 0o600) //nolint:gosec // the operator's directory
	if err != nil {
		return nil, err
	}
	if err := flock(lock); err != nil {
		_ = lock.Close()
		return nil, fmt.Errorf("%w: %s", ErrLocked, dir)
	}
	f, err := os.OpenFile(filepath.Join(dir, name+".headers"), os.O_CREATE|os.O_RDWR, 0o640) //nolint:gosec // the operator's directory
	if err != nil {
		_ = lock.Close()
		return nil, err
	}
	return &fileLog{f: f, lock: lock}, nil
}

func (l *fileLog) read(height uint32, buf []byte) error {
	_, err := l.f.ReadAt(buf, int64(height)*chain.Size)
	return err
}

func (l *fileLog) write(height uint32, data []byte) error {
	off := int64(height) * chain.Size
	// After a write that failed the size is not known (-1), so the next
	// one truncates first.
	if off != l.size {
		l.size = -1
		if err := l.f.Truncate(off); err != nil {
			return err
		}
	}
	if _, err := l.f.WriteAt(data, off); err != nil {
		l.size = -1
		return err
	}
	l.size = off + int64(len(data))
	return nil
}

func (l *fileLog) load() ([]byte, error) {
	b, err := io.ReadAll(io.NewSectionReader(l.f, 0, 1<<62))
	if err != nil {
		return nil, err
	}
	l.size = int64(len(b))
	return b[:len(b)/chain.Size*chain.Size], nil
}

func (l *fileLog) close() error {
	err := l.f.Sync()
	if cerr := l.f.Close(); err == nil {
		err = cerr
	}
	_ = l.lock.Close()
	return err
}
