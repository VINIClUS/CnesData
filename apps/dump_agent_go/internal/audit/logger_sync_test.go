//go:build linux

package audit

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestAppendFalhaQuandoALinhaNaoPodeSerSincronizada(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, os.Symlink(os.DevNull, filepath.Join(dir, "events-2026-05-04.jsonl")))
	logger := New(dir, "machine", "tenant", []byte("0123456789abcdef0123456789abcdef"))
	logger.SetTimeNow(func() time.Time { return time.Date(2026, 5, 4, 10, 0, 0, 0, time.UTC) })

	err := logger.Append(Event{Lifecycle: LifecycleExtracted})

	require.ErrorContains(t, err, "audit_sync")
}
