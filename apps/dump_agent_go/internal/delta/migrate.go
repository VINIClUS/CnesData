package delta

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"slices"
	"strconv"

	"github.com/cnesdata/dumpagent/internal/platform"
	"go.etcd.io/bbolt"
)

const (
	migrationSuffix = ".migrating"
	ownedTxKey      = "owned_tx"
)

// needsIdentityMigration reports whether another agent version wrote the file. Live records are not
// enough evidence: cleartext it already deleted stays in the free pages.
func needsIdentityMigration(db *bbolt.DB) (bool, error) {
	foreign := false
	err := db.View(func(tx *bbolt.Tx) error {
		if first, _ := tx.Cursor().First(); first == nil {
			return nil
		}
		b := tx.Bucket([]byte(identityKeyBucket))
		foreign = b == nil || !bytes.Equal(b.Get([]byte(ownedTxKey)), encodeTxID(tx))
		return nil
	})
	return foreign, err
}

// updateOwned stamps every write with its own transaction id, in the same transaction, so a crash
// cannot separate them and any write by a version without the stamp shows as a mismatch.
func updateOwned(db *bbolt.DB, fn func(*bbolt.Tx) error) error {
	return db.Update(func(tx *bbolt.Tx) error {
		if err := fn(tx); err != nil {
			return err
		}
		b, err := tx.CreateBucketIfNotExists([]byte(identityKeyBucket))
		if err != nil {
			return err
		}
		return b.Put([]byte(ownedTxKey), encodeTxID(tx))
	})
}

func encodeTxID(tx *bbolt.Tx) []byte {
	return []byte(strconv.Itoa(tx.ID()))
}

func isPendingMetadata(key, value []byte) bool {
	return string(key) == createdAtKey && len(value) != 32
}

// migrateIdentity takes ownership of db. Records are sealed while being copied to a new file
// because bbolt keeps old bytes in free pages; the rename swaps the files in one step.
func migrateIdentity(db *bbolt.DB, path string, codec *identityCodec) (*bbolt.DB, error) {
	target := path + migrationSuffix
	err := errors.Join(writeSealedCopy(db, target, codec), db.Close())
	if err == nil {
		err = platform.RenameDurable(target, path)
	}
	if err != nil {
		return nil, fmt.Errorf("delta_identity_migration: %w",
			errors.Join(err, removeIfExists(target)))
	}
	return openRestricted(path)
}

func writeSealedCopy(db *bbolt.DB, target string, codec *identityCodec) (err error) {
	if err := removeIfExists(target); err != nil {
		return err
	}
	copied, err := openRestricted(target)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, copied.Close()) }()
	return db.View(func(source *bbolt.Tx) error {
		return updateOwned(copied, func(tx *bbolt.Tx) error {
			err := source.ForEach(func(name []byte, from *bbolt.Bucket) error {
				if string(name) == identityKeyBucket {
					return nil
				}
				to, err := tx.CreateBucketIfNotExists(name)
				if err != nil {
					return err
				}
				return copyBucket(from, to, identitySealer(string(name), codec))
			})
			if err != nil {
				return err
			}
			return codec.saveCheck(tx)
		})
	})
}

type record struct{ key, value []byte }

func identitySealer(root string, codec *identityCodec) func(record) record {
	switch root {
	case committedBucket, pendingBucket, rawPendingBucket:
		return func(r record) record {
			if isSealed(r.key) || isPendingMetadata(r.key, r.value) {
				return r
			}
			key, value := codec.sealRecord(r.key, r.value)
			return record{key, value}
		}
	}
	return func(r record) record { return r }
}

func copyBucket(from, to *bbolt.Bucket, seal func(record) record) error {
	var records []record
	err := from.ForEach(func(key, value []byte) error {
		if value != nil {
			records = append(records, seal(record{key, value}))
			return nil
		}
		child, err := to.CreateBucketIfNotExists(key)
		if err != nil {
			return err
		}
		return copyBucket(from.Bucket(key), child, seal)
	})
	if err != nil {
		return err
	}
	return putSorted(to, records)
}

// putSorted sorts before writing: unordered puts in one bbolt transaction cost quadratic time.
func putSorted(b *bbolt.Bucket, records []record) error {
	slices.SortFunc(records, func(l, r record) int { return bytes.Compare(l.key, r.key) })
	for _, r := range records {
		if err := b.Put(r.key, r.value); err != nil {
			return err
		}
	}
	return nil
}

func removeIfExists(path string) error {
	if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}
