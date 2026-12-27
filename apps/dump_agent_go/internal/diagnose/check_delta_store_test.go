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
	s, err := delta.Open(path, secrets.NewStore(filepath.Join(dir, "secrets")))
	require.NoError(t, err)
	require.NoError(t, s.Close())

	cfg := Config{AppData: dir, DeltaDBPath: path}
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

func TestCheckDeltaStoreFalhaSemAChaveENaoACria(t *testing.T) {
	dir := t.TempDir()
	path, keyDir := filepath.Join(dir, "delta.db"), filepath.Join(dir, "secrets")
	s, err := delta.Open(path, secrets.NewStore(keyDir))
	require.NoError(t, err)
	require.NoError(t, s.Close())
	require.NoError(t, os.Remove(filepath.Join(keyDir, secrets.DeltaIdentity+".dpapi")))
	check := checkDeltaStore(context.Background(), Config{AppData: dir, DeltaDBPath: path})
	require.Equal(t, SeverityFail, check.Severity)
	require.Contains(t, check.Message, "delta_identity_key=unavailable")
	entries, err := os.ReadDir(keyDir)
	require.NoError(t, err)
	require.Empty(t, entries)
}

func TestCheckDeltaStoreAbreSomenteLeitura(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "delta.db")
	s, err := delta.Open(path, secrets.NewStore(filepath.Join(dir, "secrets")))
	require.NoError(t, err)
	require.NoError(t, s.Close())
	reader, err := bbolt.Open(path, 0o600, &bbolt.Options{ReadOnly: true})
	require.NoError(t, err)
	defer reader.Close()
	require.Equal(t, SeverityPass, checkDeltaStore(context.Background(),
		Config{AppData: dir, DeltaDBPath: path}).Severity)
}

func TestCheckDeltaStoreFalhaComChaveCorrompidaEmEstadoLegado(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "delta.db")
	db, err := bbolt.Open(path, 0o600, nil)
	require.NoError(t, err)
	require.NoError(t, db.Close())
	keys := secrets.NewStore(filepath.Join(dir, "secrets"))
	require.NoError(t, keys.Save(secrets.DeltaIdentity, "corrompida"))
	check := checkDeltaStore(context.Background(), Config{AppData: dir, DeltaDBPath: path})
	require.Equal(t, SeverityFail, check.Severity)
	require.Contains(t, check.Message, "delta_identity_key=invalid")
}
