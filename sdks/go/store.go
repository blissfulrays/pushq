package pushq

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"time"
)

// Store keeps the fallback's records (see WithFallback). It deals in bytes
// and standard types only, so a store needs no dependency on this package;
// the S3 store in github.com/blissfulrays/pushq/sdks/go/s3store satisfies it.
// Implementations must be safe for concurrent use, and for use by several
// processes at once if those share the store.
type Store interface {
	// Put creates or replaces the record key. It returns an error for which
	// IsStoreFull is true when the store's limits are hit.
	Put(ctx context.Context, key string, data []byte) error
	// Get returns the record, or nil and no error when it doesn't exist.
	Get(ctx context.Context, key string) ([]byte, error)
	// List returns every record key.
	List(ctx context.Context) ([]string, error)
	// Delete removes the record and its lock. A missing record is not an
	// error.
	Delete(ctx context.Context, key string) error
	// TryClaim takes the record's lock for owner for lease. It returns true
	// if there was no lock or the lock had expired, false if another claim
	// that hasn't expired holds it.
	TryClaim(ctx context.Context, key, owner string, lease time.Duration) (bool, error)
	// Release removes the lock if owner still holds it (best effort).
	Release(ctx context.Context, key, owner string) error
}

type storeFullError struct{}

func (storeFullError) Error() string   { return "pushq: fallback store is full" }
func (storeFullError) StoreFull() bool { return true }

// ErrStoreFull is returned (possibly wrapped) by DirectoryStore.Put when its
// limits are hit. Your own Store can return it too.
var ErrStoreFull error = storeFullError{}

// IsStoreFull reports whether err means a store is full: it is (or wraps)
// ErrStoreFull, or any error with a `StoreFull() bool` method that returns
// true, such as s3store.ErrStoreFull.
func IsStoreFull(err error) bool {
	if errors.Is(err, ErrStoreFull) {
		return true
	}
	var sf interface{ StoreFull() bool }
	return errors.As(err, &sf) && sf.StoreFull()
}

// lockFile is the lock object stores keep beside a record.
type lockFile struct {
	Owner     string `json:"owner"`
	ExpiresAt string `json:"expires_at"`
}

func newLock(owner string, lease time.Duration) ([]byte, error) {
	return json.Marshal(lockFile{Owner: owner, ExpiresAt: formatTime(time.Now().Add(lease))})
}

// parseLock returns the lock's owner and expiry.
func parseLock(data []byte) (lockFile, time.Time, error) {
	var l lockFile
	if err := json.Unmarshal(data, &l); err != nil {
		return l, time.Time{}, err
	}
	exp, err := time.Parse(time.RFC3339Nano, l.ExpiresAt)
	return l, exp, err
}

// DirectoryStoreOptions are DirectoryStore's limits. Zero values take the
// defaults.
type DirectoryStoreOptions struct {
	// MaxRecords caps the number of records (default 10000).
	MaxRecords int
	// MaxBytes caps the records' total size (default 100 MiB).
	MaxBytes int64
}

// DirectoryStore is a Store in a local directory: one <key>.json file per
// record (mode 0600, written atomically) and a <key>.lock file per claim.
// Several processes on one machine can share a directory.
type DirectoryStore struct {
	dir        string
	maxRecords int
	maxBytes   int64
	mu         sync.Mutex // serialises Put's limit check in this process
}

var _ Store = (*DirectoryStore)(nil)

// NewDirectoryStore opens (creating it and its parents with mode 0700 if
// missing) a directory store.
func NewDirectoryStore(dir string, opts DirectoryStoreOptions) (*DirectoryStore, error) {
	if dir == "" {
		return nil, errors.New("pushq: DirectoryStore needs a directory")
	}
	if _, err := os.Stat(dir); errors.Is(err, fs.ErrNotExist) {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return nil, err
		}
		if runtime.GOOS != "windows" {
			if err := os.Chmod(dir, 0o700); err != nil {
				return nil, err
			}
		}
	} else if err != nil {
		return nil, err
	}
	s := &DirectoryStore{dir: dir, maxRecords: opts.MaxRecords, maxBytes: opts.MaxBytes}
	if s.maxRecords <= 0 {
		s.maxRecords = 10000
	}
	if s.maxBytes <= 0 {
		s.maxBytes = 100 << 20
	}
	return s, nil
}

// checkKey rejects keys that could escape the directory.
func checkKey(key string) error {
	if key == "" || len(key) > 200 || strings.HasPrefix(key, ".") {
		return fmt.Errorf("pushq: invalid store key %q", key)
	}
	for _, r := range key {
		if !(r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '-' || r == '_') {
			return fmt.Errorf("pushq: invalid store key %q", key)
		}
	}
	return nil
}

func (s *DirectoryStore) recordPath(key string) string { return filepath.Join(s.dir, key+".json") }
func (s *DirectoryStore) lockPath(key string) string   { return filepath.Join(s.dir, key+".lock") }

// Put writes the record to a temp file, syncs it and renames it over the
// target, so readers never see a partial record. A new key fails with
// ErrStoreFull when the record count or total size would exceed the limits;
// replacing an existing key is always allowed.
func (s *DirectoryStore) Put(_ context.Context, key string, data []byte) error {
	if err := checkKey(key); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	target := s.recordPath(key)
	if _, err := os.Stat(target); errors.Is(err, fs.ErrNotExist) {
		count, size, err := s.usage()
		if err != nil {
			return err
		}
		if count+1 > s.maxRecords || size+int64(len(data)) > s.maxBytes {
			return fmt.Errorf("%w (%d records, %d bytes)", ErrStoreFull, count, size)
		}
	} else if err != nil {
		return err
	}
	var rnd [8]byte
	if _, err := rand.Read(rnd[:]); err != nil {
		return err
	}
	tmp := filepath.Join(s.dir, "."+key+"."+hex.EncodeToString(rnd[:])+".tmp")
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	_, err = f.Write(data)
	if err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err == nil {
		err = os.Rename(tmp, target)
	}
	if err != nil {
		os.Remove(tmp)
		return err
	}
	if runtime.GOOS != "windows" {
		if d, err := os.Open(s.dir); err == nil { // persist the rename
			d.Sync()
			d.Close()
		}
	}
	return nil
}

// usage counts the records and their total size.
func (s *DirectoryStore) usage() (int, int64, error) {
	entries, err := os.ReadDir(s.dir)
	if err != nil {
		return 0, 0, err
	}
	var count int
	var size int64
	for _, e := range entries {
		if isRecordFile(e.Name()) {
			if info, err := e.Info(); err == nil {
				count++
				size += info.Size()
			}
		}
	}
	return count, size, nil
}

func isRecordFile(name string) bool {
	return strings.HasSuffix(name, ".json") && !strings.HasPrefix(name, ".")
}

// Get returns the record, or nil when missing.
func (s *DirectoryStore) Get(_ context.Context, key string) ([]byte, error) {
	if err := checkKey(key); err != nil {
		return nil, err
	}
	data, err := os.ReadFile(s.recordPath(key))
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	return data, err
}

// List returns the record keys. It also removes temp files left for over
// an hour by writers that died.
func (s *DirectoryStore) List(_ context.Context) ([]string, error) {
	entries, err := os.ReadDir(s.dir)
	if err != nil {
		return nil, err
	}
	keys := []string{}
	for _, e := range entries {
		name := e.Name()
		switch {
		case isRecordFile(name):
			keys = append(keys, strings.TrimSuffix(name, ".json"))
		case strings.HasPrefix(name, ".") && strings.HasSuffix(name, ".tmp"):
			if info, err := e.Info(); err == nil && time.Since(info.ModTime()) > time.Hour {
				os.Remove(filepath.Join(s.dir, name))
			}
		}
	}
	return keys, nil
}

// Delete removes the record and its lock; missing files are fine.
func (s *DirectoryStore) Delete(_ context.Context, key string) error {
	if err := checkKey(key); err != nil {
		return err
	}
	if err := os.Remove(s.recordPath(key)); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	if err := os.Remove(s.lockPath(key)); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	return nil
}

// TryClaim creates <key>.lock exclusively. An expired lock is removed and
// the create retried once; losing that race returns false.
func (s *DirectoryStore) TryClaim(_ context.Context, key, owner string, lease time.Duration) (bool, error) {
	if err := checkKey(key); err != nil {
		return false, err
	}
	data, err := newLock(owner, lease)
	if err != nil {
		return false, err
	}
	for try := 0; ; try++ {
		ok, err := s.createLock(key, data)
		if ok || err != nil || try > 0 {
			return ok, err
		}
		path := s.lockPath(key)
		cur, err := os.ReadFile(path)
		if errors.Is(err, fs.ErrNotExist) {
			continue // released meanwhile
		}
		if err != nil {
			return false, err
		}
		if _, exp, perr := parseLock(cur); perr == nil {
			if time.Now().Before(exp) {
				return false, nil
			}
		} else if info, err := os.Stat(path); err != nil || time.Since(info.ModTime()) < lease {
			// Unreadable: maybe being written right now. Only an old one
			// is treated as expired.
			return false, nil
		}
		if err := os.Remove(path); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return false, err
		}
	}
}

// createLock creates the lock file if it doesn't exist.
func (s *DirectoryStore) createLock(key string, data []byte) (bool, error) {
	f, err := os.OpenFile(s.lockPath(key), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if errors.Is(err, fs.ErrExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	_, err = f.Write(data)
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		os.Remove(s.lockPath(key))
		return false, err
	}
	return true, nil
}

// Release removes the lock if owner holds it.
func (s *DirectoryStore) Release(_ context.Context, key, owner string) error {
	if err := checkKey(key); err != nil {
		return err
	}
	cur, err := os.ReadFile(s.lockPath(key))
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if l, _, err := parseLock(cur); err != nil || l.Owner != owner {
		return nil
	}
	if err := os.Remove(s.lockPath(key)); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	return nil
}
