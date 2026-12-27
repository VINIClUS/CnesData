package delta

import (
	"errors"
	"fmt"
	"os"

	"go.etcd.io/bbolt"
)

const migrationSuffix = ".migrating"

// needsIdentityMigration also catches cleartext written by an older agent after a rollback.
func needsIdentityMigration(db *bbolt.DB) (bool, error) {
	legacy := false
	err := db.View(func(tx *bbolt.Tx) error {
		first, _ := tx.Cursor().First()
		if first == nil {
			return nil
		}
		if tx.Bucket([]byte(identityKeyBucket)) == nil {
			legacy = true
			return nil
		}
		for _, name := range []string{committedBucket, pendingBucket, rawPendingBucket} {
			if b := tx.Bucket([]byte(name)); b != nil && hasClearIdentity(b) {
				legacy = true
			}
		}
		return nil
	})
	return legacy, err
}

func hasClearIdentity(b *bbolt.Bucket) bool {
	cursor := b.Cursor()
	for k, v := cursor.First(); k != nil; k, v = cursor.Next() {
		if v == nil {
			if hasClearIdentity(b.Bucket(k)) {
				return true
			}
			continue
		}
		if !isSealed(k) && !isPendingMetadata(k, v) {
			return true
		}
	}
	return false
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
		err = os.Rename(target, path)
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
		return copied.Update(func(tx *bbolt.Tx) error {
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

type recordWriter func(to *bbolt.Bucket, key, value []byte) error

func identitySealer(root string, codec *identityCodec) recordWriter {
	switch root {
	case committedBucket, pendingBucket, rawPendingBucket:
		return func(to *bbolt.Bucket, key, value []byte) error {
			if isSealed(key) || isPendingMetadata(key, value) {
				return to.Put(key, value)
			}
			return codec.put(to, string(key), value)
		}
	}
	return func(to *bbolt.Bucket, key, value []byte) error { return to.Put(key, value) }
}

func copyBucket(from, to *bbolt.Bucket, write recordWriter) error {
	return from.ForEach(func(key, value []byte) error {
		if value != nil {
			return write(to, key, value)
		}
		child, err := to.CreateBucketIfNotExists(key)
		if err != nil {
			return err
		}
		return copyBucket(from.Bucket(key), child, write)
	})
}

func removeIfExists(path string) error {
	if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}
