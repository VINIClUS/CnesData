package platform_test

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/cnesdata/dumpagent/internal/platform"
	"github.com/stretchr/testify/require"
)

func TestRenameDurableSubstituiODestino(t *testing.T) {
	dir := t.TempDir()
	from, to := filepath.Join(dir, "novo"), filepath.Join(dir, "atual")
	require.NoError(t, os.WriteFile(from, []byte("novo"), 0o600))
	require.NoError(t, os.WriteFile(to, []byte("antigo"), 0o600))

	require.NoError(t, platform.RenameDurable(from, to))

	got, err := os.ReadFile(to)
	require.NoError(t, err)
	require.Equal(t, "novo", string(got))
	require.NoFileExists(t, from)
}

func TestRenameDurableSemOrigemPreservaODestino(t *testing.T) {
	dir := t.TempDir()
	to := filepath.Join(dir, "atual")
	require.NoError(t, os.WriteFile(to, []byte("antigo"), 0o600))

	err := platform.RenameDurable(filepath.Join(dir, "ausente"), to)

	require.ErrorIs(t, err, os.ErrNotExist)
	got, readErr := os.ReadFile(to)
	require.NoError(t, readErr)
	require.Equal(t, "antigo", string(got))
}
