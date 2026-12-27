package delta

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/cnesdata/dumpagent/internal/secrets"
	"github.com/stretchr/testify/require"
	"go.etcd.io/bbolt"
)

const syntheticCPF = "00000000191"

type estadoLegado struct {
	path      string
	keys      *secrets.Store
	committed PendingRef
	pending   PendingRef
}

func gravaLegado(t *testing.T) estadoLegado {
	t.Helper()
	dir := t.TempDir()
	legacy := estadoLegado{path: filepath.Join(dir, "state", "delta.db"),
		keys:      secrets.NewStore(filepath.Join(dir, "secrets")),
		committed: referenciaPendente("base", 1), pending: referenciaPendente("next", 2)}
	require.NoError(t, os.MkdirAll(filepath.Dir(legacy.path), 0o700))
	alteraLegado(t, legacy.path, func(tx *bbolt.Tx) error {
		head, err := json.Marshal(chainState{SnapshotID: "base", Sequence: 1,
			ManifestSHA256: strings.Repeat("a", 64), ConfirmedRef: legacy.committed,
			ConfirmedManifest: manifestoFull("base")})
		require.NoError(t, err)
		key := []byte(legacy.committed.SourceKey.BucketPath())
		gravaLinhas(t, tx, headBucket, "", map[string][]byte{string(key): head})
		gravaLinhas(t, tx, forceFullBucket, "", map[string][]byte{string(key): []byte("gap")})
		gravaLinhas(t, tx, committedBucket, string(key),
			map[string][]byte{syntheticIdentity: hashLegado(1)})
		gravaLinhas(t, tx, rawPendingBucket, legacy.pending.path(),
			map[string][]byte{syntheticIdentity: hashLegado(2)})
		gravaLinhas(t, tx, pendingBucket, string(key)+"/velho", map[string][]byte{
			syntheticCPF + "|0000001|225125": hashLegado(3),
			createdAtKey:                     []byte(time.Now().UTC().Format(time.RFC3339Nano))})
		gravaLinhas(t, tx, committedBucket, "lixo", map[string][]byte{syntheticIdentity: hashLegado(4)})
		return nil
	})
	alteraLegado(t, legacy.path, func(tx *bbolt.Tx) error {
		return tx.Bucket([]byte(committedBucket)).DeleteBucket([]byte("lixo"))
	})
	return legacy
}

func hashLegado(fill byte) []byte {
	hash := [32]byte{fill}
	return hash[:]
}

func alteraLegado(t *testing.T, path string, change func(*bbolt.Tx) error) {
	t.Helper()
	db, err := bbolt.Open(path, 0o600, nil)
	require.NoError(t, err)
	require.NoError(t, db.Update(change))
	require.NoError(t, db.Close())
}

func gravaLinhas(t *testing.T, tx *bbolt.Tx, root, path string, rows map[string][]byte) {
	t.Helper()
	b, err := tx.CreateBucketIfNotExists([]byte(root))
	require.NoError(t, err)
	if path != "" {
		b, err = createNested(b, path)
		require.NoError(t, err)
	}
	for key, value := range rows {
		require.NoError(t, b.Put([]byte(key), value))
	}
}

func exigeDiretorioSemCPF(t *testing.T, path string) {
	t.Helper()
	entries, err := os.ReadDir(filepath.Dir(path))
	require.NoError(t, err)
	require.Len(t, entries, 1)
	data, err := os.ReadFile(path)
	require.NoError(t, err)
	require.False(t, strings.Contains(string(data), syntheticCPF), "cpf_em_claro=true")
}

func exigeEstadoMigrado(t *testing.T, legacy estadoLegado) {
	t.Helper()
	s, err := Open(legacy.path, legacy.keys)
	require.NoError(t, err)
	defer func() { require.NoError(t, s.Close()) }()
	exigeDiretorioSemCPF(t, legacy.path)
	key := legacy.committed.SourceKey
	committed, err := s.GetCommitted(key)
	require.NoError(t, err)
	require.Equal(t, map[string][32]byte{syntheticIdentity: {1}}, committed)
	snapshot, sequence, _, _, ok, err := s.ChainHead(key)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, "base", snapshot)
	require.Equal(t, uint32(1), sequence)
	reason, _, err := s.ForceFull(key)
	require.NoError(t, err)
	require.Equal(t, "gap", reason)
	stale, err := s.GarbageCollectStalePending(time.Hour)
	require.NoError(t, err)
	require.Zero(t, stale)

	require.NoError(t, s.ConfirmPending(legacy.pending, manifestoFull("next"), strings.Repeat("b", 64)))
	committed, err = s.GetCommitted(key)
	require.NoError(t, err)
	require.Equal(t, map[string][32]byte{syntheticIdentity: {2}}, committed)
}

func TestMigracaoCifraEstadoLegadoSemPerderCadeia(t *testing.T) {
	exigeEstadoMigrado(t, gravaLegado(t))
}

func TestMigracaoLimpaPaginasLivresSemRegistroVivo(t *testing.T) {
	legacy := gravaLegado(t)
	alteraLegado(t, legacy.path, func(tx *bbolt.Tx) error {
		for _, root := range []string{committedBucket, rawPendingBucket, pendingBucket} {
			require.NoError(t, tx.DeleteBucket([]byte(root)))
		}
		return nil
	})
	data, err := os.ReadFile(legacy.path)
	require.NoError(t, err)
	require.True(t, strings.Contains(string(data), syntheticCPF))
	s, err := Open(legacy.path, legacy.keys)
	require.NoError(t, err)
	require.NoError(t, s.Close())
	exigeDiretorioSemCPF(t, legacy.path)
}

func TestQuedaAntesDaTrocaMantemOriginalERefazMigracao(t *testing.T) {
	for _, crash := range []string{"copia_pronta", "copia_parcial"} {
		t.Run(crash, func(t *testing.T) {
			legacy := gravaLegado(t)
			before, err := os.ReadFile(legacy.path)
			require.NoError(t, err)
			target := legacy.path + migrationSuffix
			db, err := bbolt.Open(legacy.path, 0o600, nil)
			require.NoError(t, err)
			codec, err := openIdentityCodec(db, legacy.keys)
			require.NoError(t, err)
			require.NoError(t, writeSealedCopy(db, target, codec))
			require.NoError(t, db.Close())
			copied, err := os.ReadFile(target)
			require.NoError(t, err)
			require.False(t, strings.Contains(string(copied), syntheticCPF), "cpf_em_claro=true")
			if crash == "copia_parcial" {
				require.NoError(t, os.WriteFile(target, copied[:len(copied)/3], 0o600))
			}
			after, err := os.ReadFile(legacy.path)
			require.NoError(t, err)
			require.Equal(t, before, after)
			exigeEstadoMigrado(t, legacy)
		})
	}
}

func TestFalhaDaMigracaoPreservaBancoOriginal(t *testing.T) {
	legacy := gravaLegado(t)
	before, err := os.ReadFile(legacy.path)
	require.NoError(t, err)
	target := legacy.path + migrationSuffix
	require.NoError(t, os.MkdirAll(filepath.Join(target, "ocupado"), 0o700))
	_, err = Open(legacy.path, legacy.keys)
	require.ErrorContains(t, err, "delta_identity_migration")
	after, err := os.ReadFile(legacy.path)
	require.NoError(t, err)
	require.Equal(t, before, after)
	require.NoError(t, os.RemoveAll(target))
	exigeEstadoMigrado(t, legacy)
}

func TestRegistroEmClaroDeVersaoAntigaEMigradoAposRollback(t *testing.T) {
	legacy := gravaLegado(t)
	s, err := Open(legacy.path, legacy.keys)
	require.NoError(t, err)
	require.NoError(t, s.Close())
	other := legacy.committed.SourceKey
	other.Competencia = "202606"
	alteraLegado(t, legacy.path, func(tx *bbolt.Tx) error {
		gravaLinhas(t, tx, committedBucket, other.BucketPath(),
			map[string][]byte{syntheticIdentity: hashLegado(5)})
		return nil
	})
	s, err = Open(legacy.path, legacy.keys)
	require.NoError(t, err)
	committed, err := s.GetCommitted(other)
	require.NoError(t, err)
	require.Equal(t, map[string][32]byte{syntheticIdentity: {5}}, committed)
	require.NoError(t, s.Close())
	exigeEstadoMigrado(t, legacy)
}

func TestReaberturaDoEstadoCifradoNaoMigraDeNovo(t *testing.T) {
	legacy := gravaLegado(t)
	for range 2 {
		s, err := Open(legacy.path, legacy.keys)
		require.NoError(t, err)
		again, err := needsIdentityMigration(s.db)
		require.NoError(t, err)
		require.False(t, again)
		require.NoError(t, s.Close())
	}
}
