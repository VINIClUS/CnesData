package delta

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/cnesdata/dumpagent/internal/platform"
	"github.com/cnesdata/dumpagent/internal/secrets"
	"go.etcd.io/bbolt"
)

// Open abre o estado delta com as identidades cifradas pela chave guardada em keys.
//
// Returns: Store pronto; estado legado em claro já migrado.
// Raises: delta_identity_key=* sem a chave que cifrou o estado; erros de disco.
func Open(path string, keys *secrets.Store) (*Store, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, fmt.Errorf("ensure_dir: %w", err)
	}
	db, err := openRestricted(path)
	if err != nil {
		return nil, err
	}
	codec, err := openIdentityCodec(db, keys)
	if err != nil {
		return nil, errors.Join(err, db.Close())
	}
	legacy, err := needsIdentityMigration(db)
	if err != nil {
		return nil, errors.Join(err, db.Close())
	}
	if legacy {
		if db, err = migrateIdentity(db, path, codec); err != nil {
			return nil, err
		}
	}
	if err := db.Update(func(tx *bbolt.Tx) error { return initRoots(tx, codec) }); err != nil {
		return nil, errors.Join(fmt.Errorf("init_roots: %w", err), db.Close())
	}
	return &Store{db: db, codec: codec}, nil
}

func initRoots(tx *bbolt.Tx, codec *identityCodec) error {
	for _, name := range []string{
		committedBucket, pendingBucket, rawPendingBucket, headBucket, forceFullBucket,
	} {
		if _, err := tx.CreateBucketIfNotExists([]byte(name)); err != nil {
			return err
		}
	}
	return codec.saveCheck(tx)
}

func openRestricted(path string) (*bbolt.DB, error) {
	db, err := bbolt.Open(path, 0o600, &bbolt.Options{Timeout: 5 * time.Second})
	if err != nil {
		return nil, fmt.Errorf("bbolt_open: %w", err)
	}
	if err := platform.RestrictStatePath(path); err != nil {
		return nil, errors.Join(fmt.Errorf("restrict_state=%w", err), db.Close())
	}
	return db, nil
}
