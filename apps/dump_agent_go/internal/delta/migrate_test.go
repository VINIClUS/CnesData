package delta

import (
	"bytes"
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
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

func TestQuedaDepoisDaTrocaAbreEstadoMigrado(t *testing.T) {
	legacy := gravaLegado(t)
	db, err := bbolt.Open(legacy.path, 0o600, nil)
	require.NoError(t, err)
	codec, err := openIdentityCodec(db, legacy.keys, true)
	require.NoError(t, err)
	db, err = migrateIdentity(db, legacy.path, codec)
	require.NoError(t, err)
	require.NoError(t, db.Close())
	exigeEstadoMigrado(t, legacy)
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
			codec, err := openIdentityCodec(db, legacy.keys, true)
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
	reopen := func() os.FileInfo {
		s, err := Open(legacy.path, legacy.keys)
		require.NoError(t, err)
		require.NoError(t, s.Close())
		info, err := os.Stat(legacy.path)
		require.NoError(t, err)
		return info
	}
	first := reopen()
	require.True(t, os.SameFile(first, reopen()))
}

func TestResiduoDeVersaoAntigaSaiMesmoSemRegistroVivoEmClaro(t *testing.T) {
	legacy := gravaLegado(t)
	s, err := Open(legacy.path, legacy.keys)
	require.NoError(t, err)
	require.NoError(t, s.Close())
	stale := referenciaPendente("descartado", 9)
	rows := make(map[string][]byte, 800)
	for i := range 800 {
		rows[fmt.Sprintf("%s-%04d", syntheticIdentity, i)] = hashLegado(6)
	}
	alteraLegado(t, legacy.path, func(tx *bbolt.Tx) error {
		gravaLinhas(t, tx, rawPendingBucket, stale.path(), rows)
		return nil
	})
	alteraLegado(t, legacy.path, func(tx *bbolt.Tx) error {
		return deleteNestedPrune(tx.Bucket([]byte(rawPendingBucket)), stale.path())
	})
	data, err := os.ReadFile(legacy.path)
	require.NoError(t, err)
	require.True(t, strings.Contains(string(data), syntheticCPF))
	exigeEstadoMigrado(t, legacy)
}

func TestEscritasDoProprioAgenteNaoForcamRecopia(t *testing.T) {
	s := abreStore(t)
	ref, other := referenciaPendente("full", 1), referenciaPendente("outro", 2)
	var pending *PendingTx
	begin := func(open func() (*PendingTx, error)) func() error {
		return func() (err error) {
			pending, err = open()
			return err
		}
	}
	steps := []struct {
		name  string
		write func() error
	}{
		{"abertura", func() error { return nil }},
		{"begin_ref", begin(func() (*PendingTx, error) { return s.BeginPendingRef(ref) })},
		{"put", func() error { return pending.Put("pk", [32]byte{1}) }},
		{"replace", func() error { return pending.Replace(map[string][32]byte{"pk": {2}}) }},
		{"confirm", func() error {
			return s.ConfirmPending(ref, manifestoFull(ref.JobID), strings.Repeat("a", 64))
		}},
		{"require_full", func() error { return s.RequireFull(ref, "gap") }},
		{"begin_abortado", begin(func() (*PendingTx, error) { return s.BeginPendingRef(other) })},
		{"abort", func() error { pending.Abort(); return nil }},
		{"begin_legado", begin(func() (*PendingTx, error) { return s.BeginPending(ref.SourceKey, "job") })},
		{"commit", func() error { return pending.Commit() }},
		{"gc", func() error { _, err := s.GarbageCollectStalePending(0); return err }},
		{"reconcile", func() error { _, err := s.ReconcileRawPending(nil); return err }},
	}
	for _, step := range steps {
		require.NoError(t, step.write(), step.name)
		foreign, err := needsIdentityMigration(s.db)
		require.NoError(t, err)
		require.False(t, foreign, step.name)
	}
	require.Error(t, s.update(func(*bbolt.Tx) error { return ErrPendingExists }))
	foreign, err := needsIdentityMigration(s.db)
	require.NoError(t, err)
	require.False(t, foreign)
}

// The oversized key makes Put fail midway, so the bucket shows what had been written before it.
func TestMigracaoGravaEmOrdemDeChave(t *testing.T) {
	s := abreStore(t)
	const total, oversized = 500, 250
	name := func(i int) string { return fmt.Sprintf("%04d", i) }
	reversed := func(r record) record {
		i, err := strconv.Atoi(string(r.key))
		require.NoError(t, err)
		key := name(total - i)
		if total-i == oversized {
			key += strings.Repeat("x", bbolt.MaxKeySize)
		}
		return record{[]byte(key), r.value}
	}
	var want, written []string
	for i := 1; i < oversized; i++ {
		want = append(want, name(i))
	}
	err := s.db.Update(func(tx *bbolt.Tx) error {
		from, err := tx.CreateBucket([]byte("origem"))
		require.NoError(t, err)
		for i := range total {
			require.NoError(t, from.Put([]byte(name(i)), []byte("v")))
		}
		to, err := tx.CreateBucket([]byte("destino"))
		require.NoError(t, err)
		err = copyBucket(from, to, reversed)
		require.NoError(t, to.ForEach(func(key, _ []byte) error {
			written = append(written, string(key))
			return nil
		}))
		return err
	})
	require.ErrorIs(t, err, bbolt.ErrKeyTooLarge)
	require.Equal(t, want, written)
}

func TestGravacaoEmLoteSegueOrdemDaChaveCifrada(t *testing.T) {
	s := abreStore(t)
	codec, err := newIdentityCodec(bytes.Repeat([]byte{7}, identityKeySize))
	require.NoError(t, err)
	oversized := strings.Repeat("x", bbolt.MaxKeySize)
	limit, _ := codec.sealRecord([]byte(oversized), nil)
	hashes := map[string][32]byte{oversized: {}}
	var want []string
	for i := range 500 {
		identity := fmt.Sprintf("%04d", i)
		hashes[identity] = [32]byte{byte(i), byte(i >> 8)}
		if key, _ := codec.sealRecord([]byte(identity), nil); bytes.Compare(key, limit) < 0 {
			want = append(want, identity)
		}
	}
	require.NotEmpty(t, want)
	written := map[string][32]byte{}
	err = s.db.Update(func(tx *bbolt.Tx) error {
		b, err := tx.CreateBucket([]byte("destino"))
		require.NoError(t, err)
		err = codec.putAll(b, hashes)
		require.NoError(t, b.ForEach(func(key, value []byte) error {
			identity, hash, err := codec.read(key, value)
			written[identity] = hash
			return err
		}))
		return err
	})
	require.ErrorIs(t, err, bbolt.ErrKeyTooLarge)
	require.ElementsMatch(t, want, slices.Collect(maps.Keys(written)))
	for identity, hash := range written {
		require.Equal(t, hashes[identity], hash, identity)
	}
}

// Rollback hides the write order from callers. The batch rejects the empty identity before writing
// anything; a loop over the map would return either error, depending on the iteration order.
func TestReplaceECommitGravamEmLote(t *testing.T) {
	s := abreStore(t)
	ref := referenciaPendente("full", 1)
	raw, err := s.BeginPendingRef(ref)
	require.NoError(t, err)
	legacy, err := s.BeginPending(ref.SourceKey, "job")
	require.NoError(t, err)
	invalid := map[string][32]byte{"": {}, strings.Repeat("x", bbolt.MaxKeySize): {}}
	for identity, hash := range invalid {
		require.NoError(t, legacy.Put(identity, hash))
	}
	for range 64 {
		require.ErrorIs(t, raw.Replace(invalid), bbolt.ErrKeyRequired)
		require.ErrorIs(t, legacy.Commit(), bbolt.ErrKeyRequired)
	}
}
