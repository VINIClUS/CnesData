//go:build integration && windows

package delta

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/cnesdata/dumpagent/internal/secrets"
	"github.com/stretchr/testify/require"
	"go.etcd.io/bbolt"
	"golang.org/x/sys/windows"
)

func exigeDACLPrivada(t *testing.T, path string) {
	t.Helper()
	sd, err := windows.GetNamedSecurityInfo(
		path, windows.SE_FILE_OBJECT, windows.DACL_SECURITY_INFORMATION)
	require.NoError(t, err)
	sddl := sd.String()
	require.True(t, strings.HasPrefix(sddl, "D:P"), sddl)
	require.Equal(t, 2, strings.Count(sddl, "("), sddl)
	require.Contains(t, sddl, ";;;SY)")
	require.Contains(t, sddl, ";;;BA)")
}

func caminhoDaChave(legacy estadoLegado) string {
	root := filepath.Dir(filepath.Dir(legacy.path))
	return filepath.Join(root, "secrets", secrets.DeltaIdentity+".dpapi")
}

func infoPorHandle(t *testing.T, path string) os.FileInfo {
	t.Helper()
	file, err := os.Open(path)
	require.NoError(t, err)
	info, err := file.Stat()
	require.NoError(t, errors.Join(err, file.Close()))
	return info
}

func TestWindowsDPAPIGravaELeAChave(t *testing.T) {
	dir := t.TempDir()
	keys := secrets.NewStore(dir)
	const plain = "chave-sintetica-0123456789"

	require.NoError(t, keys.Save(secrets.DeltaIdentity, plain))
	require.NoError(t, keys.Save(secrets.DeltaIdentity, plain))

	stored, err := os.ReadFile(filepath.Join(dir, secrets.DeltaIdentity+".dpapi"))
	require.NoError(t, err)
	require.False(t, bytes.Contains(stored, []byte(plain)), "chave_em_claro=true")
	loaded, err := keys.Load(secrets.DeltaIdentity)
	require.NoError(t, err)
	require.Equal(t, plain, loaded)
}

func TestWindowsDACLRestritaNaChaveENaCopiaDaMigracao(t *testing.T) {
	legacy := gravaLegado(t)
	db, err := bbolt.Open(legacy.path, 0o600, nil)
	require.NoError(t, err)
	defer func() { require.NoError(t, db.Close()) }()
	codec, err := openIdentityCodec(db, legacy.keys, true)
	require.NoError(t, err)
	target := legacy.path + migrationSuffix

	require.NoError(t, writeSealedCopy(db, target, codec))

	exigeDACLPrivada(t, caminhoDaChave(legacy))
	exigeDACLPrivada(t, target)
}

func TestWindowsMigraLegadoENaoMigraDeNovo(t *testing.T) {
	legacy := gravaLegado(t)

	exigeEstadoMigrado(t, legacy)

	exigeDACLPrivada(t, legacy.path)
	first := infoPorHandle(t, legacy.path)
	s, err := Open(legacy.path, legacy.keys)
	require.NoError(t, err)
	require.NoError(t, s.Close())
	require.True(t, os.SameFile(first, infoPorHandle(t, legacy.path)))
}

func TestWindowsTrocaComBancoAbertoPreservaOriginalERecupera(t *testing.T) {
	legacy := gravaLegado(t)
	before, err := os.ReadFile(legacy.path)
	require.NoError(t, err)
	holder, err := os.Open(legacy.path)
	require.NoError(t, err)
	defer func() { _ = holder.Close() }()

	_, err = Open(legacy.path, legacy.keys)

	require.ErrorContains(t, err, "delta_identity_migration")
	require.ErrorContains(t, err, "rename")
	require.NoFileExists(t, legacy.path+migrationSuffix)
	after, err := os.ReadFile(legacy.path)
	require.NoError(t, err)
	require.Equal(t, before, after)
	require.NoError(t, holder.Close())
	exigeEstadoMigrado(t, legacy)
}
