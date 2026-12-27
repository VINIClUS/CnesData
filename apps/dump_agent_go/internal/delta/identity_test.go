package delta

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/cnesdata/dumpagent/internal/secrets"
	"github.com/stretchr/testify/require"
	"go.etcd.io/bbolt"
)

const syntheticIdentity = `{"Identity":"[\"00000000191\",\"0000001\",null,\"1\",\"S\"]","Occurrence":0}`

func chaveDeTeste(t *testing.T, fill byte) *identityCodec {
	t.Helper()
	codec, err := newIdentityCodec(bytes.Repeat([]byte{fill}, identityKeySize))
	require.NoError(t, err)
	return codec
}

func TestCifraDaIdentidadeEDeterministicaEReversivel(t *testing.T) {
	first, second := chaveDeTeste(t, 1), chaveDeTeste(t, 1)
	sealed := first.seal(identityContext, []byte(syntheticIdentity))
	require.Equal(t, sealed, second.seal(identityContext, []byte(syntheticIdentity)))
	require.NotContains(t, string(sealed), "00000000191")
	plain, err := second.open(identityContext, sealed)
	require.NoError(t, err)
	require.Equal(t, syntheticIdentity, string(plain))
	require.NotEqual(t, sealed, chaveDeTeste(t, 2).seal(identityContext, []byte(syntheticIdentity)))
}

func TestCifraRecusaAdulteracaoContextoEChaveErrados(t *testing.T) {
	codec := chaveDeTeste(t, 1)
	sealed := codec.seal(identityContext, []byte(syntheticIdentity))
	for i := range sealed {
		changed := bytes.Clone(sealed)
		changed[i] ^= 1
		_, err := codec.open(identityContext, changed)
		require.Error(t, err)
	}
	for _, invalid := range [][]byte{nil, sealed[:5], sealed[:13], []byte(syntheticIdentity)} {
		_, err := codec.open(identityContext, invalid)
		require.Error(t, err)
	}
	_, err := codec.open("outro", sealed)
	require.Error(t, err)
	_, err = chaveDeTeste(t, 2).open(identityContext, sealed)
	require.Error(t, err)
}

func TestHashDoConteudoNaoFicaLegivelNoArquivo(t *testing.T) {
	path := filepath.Join(t.TempDir(), "delta.db")
	s, err := Open(path, secrets.NewStore(filepath.Dir(path)))
	require.NoError(t, err)
	ref, hash := referenciaPendente("full", 1), sha256.Sum256([]byte("00000000191"))
	pending, err := s.BeginPendingRef(ref)
	require.NoError(t, err)
	require.NoError(t, pending.Replace(map[string][32]byte{syntheticIdentity: hash}))
	require.NoError(t, s.ConfirmPending(ref, manifestoFull(ref.JobID), strings.Repeat("a", 64)))
	committed, err := s.GetCommitted(ref.SourceKey)
	require.NoError(t, err)
	require.Equal(t, map[string][32]byte{syntheticIdentity: hash}, committed)
	require.NoError(t, s.Close())
	data, err := os.ReadFile(path)
	require.NoError(t, err)
	require.False(t, bytes.Contains(data, hash[:]))
}

func TestChavePerdidaOuTrocadaFalhaFechadoSemAlterarEstado(t *testing.T) {
	path := filepath.Join(t.TempDir(), "delta.db")
	keys := secrets.NewStore(filepath.Dir(path))
	s, err := Open(path, keys)
	require.NoError(t, err)
	ref := referenciaPendente("full", 1)
	confirmaFull(t, s, ref)
	require.NoError(t, s.Close())
	before, err := os.ReadFile(path)
	require.NoError(t, err)
	original, err := keys.Load(secrets.DeltaIdentity)
	require.NoError(t, err)

	keyPath := filepath.Join(filepath.Dir(path), secrets.DeltaIdentity+".dpapi")
	require.NoError(t, os.Remove(keyPath))
	_, err = Open(path, keys)
	require.ErrorIs(t, err, secrets.ErrNotSet)
	require.NoFileExists(t, keyPath)
	_, err = Open(path, nil)
	require.ErrorContains(t, err, "delta_identity_key=unconfigured")
	for key, want := range map[string]string{
		strings.Repeat("ab", 32): "mismatch", "nao-hex": "invalid", "abcd": "invalid",
	} {
		require.NoError(t, keys.Save(secrets.DeltaIdentity, key))
		_, err = Open(path, keys)
		require.ErrorContains(t, err, "delta_identity_key="+want)
	}
	after, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, before, after)

	require.NoError(t, keys.Save(secrets.DeltaIdentity, original))
	s, err = Open(path, keys)
	require.NoError(t, err)
	defer s.Close()
	committed, err := s.GetCommitted(ref.SourceKey)
	require.NoError(t, err)
	require.Equal(t, map[string][32]byte{"base": {1}}, committed)
}

func TestRegistroEmClaroNoEstadoCifradoNaoELido(t *testing.T) {
	s := abreStore(t)
	ref := referenciaPendente("full", 1)
	confirmaFull(t, s, ref)
	require.NoError(t, s.db.Update(func(tx *bbolt.Tx) error {
		b := navigate(tx.Bucket([]byte(committedBucket)), ref.SourceKey.BucketPath())
		return b.Put([]byte(syntheticIdentity), make([]byte, 32))
	}))
	_, err := s.GetCommitted(ref.SourceKey)
	require.ErrorContains(t, err, "delta_record=unsealed")
}

// Expected values come from an independent implementation (Python cryptography).
func TestCifraReproduzVetorConhecido(t *testing.T) {
	codec := chaveDeTeste(t, 1)
	key, value := codec.sealRecord([]byte("00000000191"), bytes.Repeat([]byte{7}, 32))
	require.Equal(t, "01bd8e694035f20ecd7ce9edfbaa87a4881c995836cdef903554d3132496c3910e64c1d6e1b7af18",
		hex.EncodeToString(key))
	require.Equal(t, "01a5376d58bf02f817c1d93d32d441038db3bc7bd48fbb1bdc241f2d16be3afe279067dfaa15d3f7"+
		"e4711c3d969cc1e54013a4c1de336c5b6a10ec2b14", hex.EncodeToString(value))
}

func TestNonceMudaComTextoEComContexto(t *testing.T) {
	codec := chaveDeTeste(t, 1)
	nonce := func(context, plain string) string {
		return string(codec.seal(context, []byte(plain))[1 : 1+codec.aead.NonceSize()])
	}
	require.NotEqual(t, nonce("a", "x"), nonce("a", "y"))
	require.NotEqual(t, nonce("a", "x"), nonce("b", "x"))
	require.NotEqual(t, nonce("a", "bx"), nonce("ab", "x"))
}

func TestHashTrocadoEntreIdentidadesERecusado(t *testing.T) {
	codec := chaveDeTeste(t, 1)
	first, firstHash := codec.sealRecord([]byte("a"), make([]byte, 32))
	_, secondHash := codec.sealRecord([]byte("b"), make([]byte, 32))
	_, _, err := codec.read(first, firstHash)
	require.NoError(t, err)
	_, _, err = codec.read(first, secondHash)
	require.ErrorContains(t, err, "delta_record=unauthenticated")
}
