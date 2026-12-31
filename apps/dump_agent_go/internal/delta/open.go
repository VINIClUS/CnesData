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
	if err := ensureKeyBeforeState(path, keys); err != nil {
		return nil, err
	}
	db, err := openRestricted(path)
	if err != nil {
		return nil, err
	}
	codec, err := openIdentityCodec(db, keys, true)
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
	// A migration whose swap was not synced is not redone, so the entry is synced on every open.
	if err := platform.SyncDir(filepath.Dir(path)); err != nil {
		return nil, errors.Join(fmt.Errorf("delta_state_sync: %w", err), db.Close())
	}
	if err := updateOwned(db, func(tx *bbolt.Tx) error { return initRoots(tx, codec) }); err != nil {
		return nil, errors.Join(fmt.Errorf("init_roots: %w", err), db.Close())
	}
	return &Store{db: db, codec: codec}, nil
}

func ensureKeyBeforeState(path string, keys *secrets.Store) error {
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		return nil
	}
	_, err := loadIdentityKey(keys, true)
	return err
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

// Verify confere em leitura se keys abre o estado; não cria chave nem migra.
//
// Raises: delta_identity_key=* com a chave ausente ou trocada; bbolt_open com o arquivo inválido.
func Verify(path string, keys *secrets.Store, timeout time.Duration) (err error) {
	db, err := bbolt.Open(path, 0o600, &bbolt.Options{ReadOnly: true, Timeout: timeout})
	if err != nil {
		return fmt.Errorf("bbolt_open: %w", err)
	}
	defer func() { err = errors.Join(err, db.Close()) }()
	check, err := readKeyCheck(db)
	if err != nil {
		return err
	}
	_, err = openIdentityCodec(db, keys, false)
	if check == nil && errors.Is(err, secrets.ErrNotSet) {
		return nil
	}
	return err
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
