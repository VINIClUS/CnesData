package secrets_test

import (
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/cnesdata/dumpagent/internal/secrets"
	"github.com/stretchr/testify/require"
)

func TestSaveFalhaQuandoODiretorioNaoSincroniza(t *testing.T) {
	if runtime.GOOS == "windows" || os.Geteuid() == 0 {
		t.Skip("chmod does not make directory fsync fail here")
	}
	for name, blocked := range map[string]string{"do_segredo": "state/secrets", "pai": "state"} {
		t.Run(name, func(t *testing.T) {
			root := t.TempDir()
			dir := filepath.Join(root, "state", "secrets")
			require.NoError(t, os.MkdirAll(dir, 0o700))
			target := filepath.Join(root, blocked)
			require.NoError(t, os.Chmod(target, 0o300))
			t.Cleanup(func() { require.NoError(t, os.Chmod(target, 0o700)) })

			err := secrets.NewStore(dir).Save("cnes", "senha")

			require.ErrorIs(t, err, os.ErrPermission)
		})
	}
}
