// Package secrets stores per-FB-source passwords:
//   - Windows: DPAPI-wrapped (CRYPTPROTECT_LOCAL_MACHINE).
//   - Linux/Mac (dev/CI): plaintext file with mode 0600.
//
// Either way, file path is <dir>/<source>.dpapi.
package secrets

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/cnesdata/dumpagent/internal/platform"
)

// ErrNotSet signals the secret file does not exist for a source.
var ErrNotSet = errors.New("secret_not_set")

// DeltaIdentity names the key that seals identities in the delta state. ValidateSource rejects it
// so that set-secret cannot overwrite the key and orphan the state.
const DeltaIdentity = "delta_identity"

// Store wraps a directory of <source>.dpapi files.
type Store struct {
	dir string
}

// NewStore returns a Store rooted at dir. Save creates dir if missing.
func NewStore(dir string) *Store {
	return &Store{dir: dir}
}

// ValidateSource rejects bad source names. cnes/sihd/bpa are FB credential
// sources; sia is DBF-only (no FB credentials); audit_hmac persists the
// audit-log HMAC key.
func ValidateSource(name string) error {
	switch name {
	case "cnes", "sihd", "bpa", "audit_hmac":
		return nil
	default:
		return fmt.Errorf("invalid_source name=%q", name)
	}
}

func validateName(name string) error {
	if name == DeltaIdentity {
		return nil
	}
	return ValidateSource(name)
}

// Save writes the password for the given source. Atomic via .tmp +
// rename. DPAPI on Windows; plaintext+0600 on Linux.
func (s *Store) Save(source, password string) error {
	if err := validateName(source); err != nil {
		return err
	}
	if password == "" {
		return errors.New("password_empty")
	}
	if err := os.MkdirAll(s.dir, 0o755); err != nil {
		return fmt.Errorf("mkdir_secrets_dir: %w", err)
	}
	if err := platform.RestrictStateTree(s.dir); err != nil {
		return fmt.Errorf("restrict_secrets_dir=%w", err)
	}
	wrapped, err := wrapForStorage([]byte(password))
	if err != nil {
		return fmt.Errorf("wrap_secret: %w", err)
	}
	final := s.pathFor(source)
	tmp := final + ".tmp"
	if err := writeSynced(tmp, wrapped); err != nil {
		return fmt.Errorf("write_tmp: %w", err)
	}
	if err := platform.RenameDurable(tmp, final); err != nil {
		_ = os.Remove(tmp)
		return fmt.Errorf("rename: %w", err)
	}
	if err := platform.SyncDir(filepath.Dir(s.dir)); err != nil {
		return fmt.Errorf("sync_secrets_parent: %w", err)
	}
	if err := platform.RestrictStatePath(final); err != nil {
		return fmt.Errorf("restrict_secret_file=%w", err)
	}
	return nil
}

func writeSynced(path string, data []byte) error {
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	_, err = file.Write(data)
	if err == nil {
		err = file.Sync()
	}
	return errors.Join(err, file.Close())
}

// Load returns the password for the source. ErrNotSet if file missing.
func (s *Store) Load(source string) (string, error) {
	if err := validateName(source); err != nil {
		return "", err
	}
	data, err := os.ReadFile(s.pathFor(source))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return "", ErrNotSet
		}
		return "", fmt.Errorf("read_secret: %w", err)
	}
	plain, err := unwrapFromStorage(data)
	if err != nil {
		return "", fmt.Errorf("unwrap_secret: %w", err)
	}
	return strings.TrimRight(string(plain), "\r\n"), nil
}

func (s *Store) pathFor(source string) string {
	return filepath.Join(s.dir, source+".dpapi")
}
