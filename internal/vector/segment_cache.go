package vector

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"sync"
)

// SegmentCache manages local disk-backed .vseg files for zero-copy mmap mounts.
// Files are content-addressed by SHA-256 and reference-counted so active mmap
// readers are never unlinked while in use and obsolete segments are reclaimed.
type SegmentCache struct {
	mu      sync.Mutex
	dir     string
	tempDir bool
	closed  bool
	refs    map[string]int
	paths   map[string]string
}

func NewSegmentCache(dir string) (*SegmentCache, error) {
	tempDir := false
	if dir == "" {
		var err error
		dir, err = os.MkdirTemp("", "vecdb-segments-*")
		if err != nil {
			return nil, err
		}
		tempDir = true
	} else if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	return &SegmentCache{
		dir:     dir,
		tempDir: tempDir,
		refs:    map[string]int{},
		paths:   map[string]string{},
	}, nil
}

func (c *SegmentCache) Dir() string { return c.dir }

// Put writes a .vseg payload atomically under its SHA-256 key (if absent) and
// increments its reference count, returning (sha256Hex, localPath).
func (c *SegmentCache) Put(data []byte) (string, string, error) {
	sum := sha256.Sum256(data)
	key := hex.EncodeToString(sum[:])

	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return "", "", errors.New("segment cache closed")
	}
	if p, ok := c.paths[key]; ok {
		c.refs[key]++
		c.mu.Unlock()
		return key, p, nil
	}
	path := filepath.Join(c.dir, key+".vseg")
	c.mu.Unlock()

	if _, err := os.Stat(path); err != nil {
		if err := WriteSealedSegmentFile(path, data); err != nil {
			return "", "", err
		}
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		_ = os.Remove(path)
		return "", "", errors.New("segment cache closed")
	}
	c.paths[key] = path
	c.refs[key]++
	return key, path, nil
}

// Acquire increments the reference count for an already-cached segment key.
func (c *SegmentCache) Acquire(key string) (string, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return "", false
	}
	p, ok := c.paths[key]
	if !ok {
		return "", false
	}
	c.refs[key]++
	return p, true
}

// Release decrements the reference count and removes the local .vseg file once
// no segment handle references it.
func (c *SegmentCache) Release(key string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if key == "" {
		return
	}
	n := c.refs[key]
	if n <= 1 {
		delete(c.refs, key)
		if p, ok := c.paths[key]; ok {
			delete(c.paths, key)
			_ = os.Remove(p)
		}
		return
	}
	c.refs[key] = n - 1
}

// Close removes any temporary cache directory created by NewSegmentCache("").
func (c *SegmentCache) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil
	}
	c.closed = true
	for key, p := range c.paths {
		_ = os.Remove(p)
		delete(c.paths, key)
		delete(c.refs, key)
	}
	if c.tempDir {
		return os.RemoveAll(c.dir)
	}
	return nil
}

func (c *SegmentCache) CachedFiles() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.paths)
}
