package delta

import (
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/cnesdata/dumpagent/internal/secrets"
	"github.com/stretchr/testify/require"
)

// Without read permission the rename still works, but the directory cannot be opened for fsync.
func impedeSync(t *testing.T, dir string) func() {
	t.Helper()
	if runtime.GOOS == "windows" || os.Geteuid() == 0 {
		t.Skip("chmod does not make directory fsync fail here")
	}
	require.NoError(t, os.MkdirAll(dir, 0o700))
	require.NoError(t, os.Chmod(dir, 0o300))
	restore := func() { require.NoError(t, os.Chmod(dir, 0o700)) }
	t.Cleanup(restore)
	return restore
}

func exigeFalha(t *testing.T, path string, keys *secrets.Store, want string) {
	t.Helper()
	s, err := Open(path, keys)
	if err == nil {
		require.NoError(t, s.Close())
	}
	require.ErrorContains(t, err, want)
}

func TestFalhaNoSyncDaChaveImpedeCriarOBanco(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "state", "delta.db")
	keys := secrets.NewStore(filepath.Join(dir, "secrets"))
	restore := impedeSync(t, filepath.Join(dir, "secrets"))

	exigeFalha(t, path, keys, "delta_identity_key=save")
	require.NoFileExists(t, path)

	restore()
	s, err := Open(path, keys)
	require.NoError(t, err)
	require.NoError(t, s.Close())
}

func TestFalhaNoSyncDaChaveImpedeMigrarOBanco(t *testing.T) {
	legacy := gravaLegado(t)
	secretsDir := filepath.Join(filepath.Dir(filepath.Dir(legacy.path)), "secrets")
	before, err := os.ReadFile(legacy.path)
	require.NoError(t, err)
	restore := impedeSync(t, secretsDir)
	exigeBancoIntacto := func() {
		exigeFalha(t, legacy.path, legacy.keys, "delta_identity_key=save")
		after, err := os.ReadFile(legacy.path)
		require.NoError(t, err)
		require.Equal(t, before, after)
	}

	exigeBancoIntacto()
	require.FileExists(t, filepath.Join(secretsDir, secrets.DeltaIdentity+".dpapi"))
	key, err := legacy.keys.Load(secrets.DeltaIdentity)
	require.NoError(t, err)
	exigeBancoIntacto()

	restore()
	exigeEstadoMigrado(t, legacy)
	kept, err := legacy.keys.Load(secrets.DeltaIdentity)
	require.NoError(t, err)
	require.Equal(t, key, kept)
}

func TestFalhaNoSyncDaTrocaFalhaAMigracao(t *testing.T) {
	legacy := gravaLegado(t)
	restore := impedeSync(t, filepath.Dir(legacy.path))

	exigeFalha(t, legacy.path, legacy.keys, "delta_identity_migration")
	exigeFalha(t, legacy.path, legacy.keys, "delta_state_sync")

	restore()
	exigeEstadoMigrado(t, legacy)
}
