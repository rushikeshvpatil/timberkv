package timberkv

import (
	"errors"
	"os"
	"path/filepath"
	"sync"
)

// ErrDBClosed is returned when an operation is attempted on a closed DB.
var ErrDBClosed = errors.New("timberkv: database is closed")

// DB is the main LSM-tree key-value storage engine.
type DB struct {
	mu       sync.RWMutex
	dir      string
	memtable *Skiplist
	wal      *WAL
	closed   bool
}

// OpenDB opens (or creates) a timberkv database in dir and recovers any uncommitted
// writes from wal.log into the MemTable.
func OpenDB(dir string) (*DB, error) {
	if err := os.MkdirAll(dir, 0755); err != nil {
		return nil, err
	}

	wal, err := OpenWAL(filepath.Join(dir, "wal.log"))
	if err != nil {
		return nil, err
	}

	mem := NewSkipList()
	if err := wal.Replay(mem); err != nil {
		_ = wal.Close()
		return nil, err
	}

	return &DB{
		dir:      dir,
		memtable: mem,
		wal:      wal,
	}, nil
}

// Put writes a key-value pair to the WAL first for durability, then inserts into the MemTable.
func (db *DB) Put(key, value string) error {
	db.mu.Lock()
	defer db.mu.Unlock()

	if db.closed {
		return ErrDBClosed
	}
	if err := db.wal.Append(key, value, false); err != nil {
		return err
	}
	db.memtable.Put(key, value, false)
	return nil
}

// Delete persists a tombstone record to the WAL and marks the key deleted in the MemTable.
func (db *DB) Delete(key string) error {
	db.mu.Lock()
	defer db.mu.Unlock()

	if db.closed {
		return ErrDBClosed
	}
	if err := db.wal.Append(key, "", true); err != nil {
		return err
	}
	db.memtable.Delete(key)
	return nil
}

// Get retrieves the value for key if it exists and is not deleted.
func (db *DB) Get(key string) (string, bool) {
	db.mu.RLock()
	defer db.mu.RUnlock()

	if db.closed {
		return "", false
	}
	node, ok := db.memtable.Get(key)
	if !ok || node.Tombstone {
		return "", false
	}
	return node.Value, true
}

// Close closes the underlying WAL and marks the database closed.
func (db *DB) Close() error {
	db.mu.Lock()
	defer db.mu.Unlock()

	if db.closed {
		return nil
	}
	db.closed = true
	return db.wal.Close()
}
