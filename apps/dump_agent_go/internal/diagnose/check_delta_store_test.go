package diagnose

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/cnesdata/dumpagent/internal/delta"
	"github.com/cnesdata/dumpagent/internal/secrets"
	"github.com/stretchr/testify/require"
	"go.etcd.io/bbolt"
)

func TestCheckDeltaStore_AbsentReturnsWARN(t *testing.T) {
	cfg := Config{DeltaDBPath: filepath.Join(t.TempDir(), "delta.db")}
	check := checkDeltaStore(context.Background(), cfg)
	require.Equal(t, "delta_store", check.Name)
	require.Equal(t, SeverityWarn, check.Severity)
}

func TestCheckDeltaStore_PathUnsetReturnsWARN(t *testing.T) {
	cfg := Config{}
	check := checkDeltaStore(context.Background(), cfg)
	require.Equal(t, "delta_store", check.Name)
	require.Equal(t, SeverityWarn, check.Severity)
}

func TestCheckDeltaStore_PresentEmptyPasses(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "delta.db")
	s, err := delta.Open(path, secrets.NewStore(filepath.Dir(path)))
	require.NoError(t, err)
	require.NoError(t, s.Close())

	cfg := Config{DeltaDBPath: path}
	check := checkDeltaStore(context.Background(), cfg)
	require.Equal(t, SeverityPass, check.Severity)
	require.Contains(t, check.Fields, "committed_buckets")
	require.Contains(t, check.Fields, "pending_buckets")
}

func TestCheckDeltaStoreNaoCriaChaveNemAlteraEstadoLegado(t *testing.T) {
	path := filepath.Join(t.TempDir(), "delta.db")
	db, err := bbolt.Open(path, 0o600, nil)
	require.NoError(t, err)
	require.NoError(t, db.Close())
	before, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, SeverityPass,
		checkDeltaStore(context.Background(), Config{DeltaDBPath: path}).Severity)
	after, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, before, after)
	entries, err := os.ReadDir(filepath.Dir(path))
	require.NoError(t, err)
	require.Len(t, entries, 1)
}
