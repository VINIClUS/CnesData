package queue

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func readStage(t *testing.T, out *Outbox, key []byte) uint8 {
	t.Helper()
	var stage uint8
	require.NoError(t, out.UpdateRawStage(key, func(current uint8) uint8 {
		stage = current
		return current
	}))
	return stage
}

func TestEstagioDeAuditoriaSobreviveReinicioEMorreComOEnvelope(t *testing.T) {
	out, path := newTestOutbox(t)
	require.NoError(t, out.Append(rawEnvelope(t, "job", 1)))
	items, err := out.Peek(10)
	require.NoError(t, err)
	require.NoError(t, out.UpdateRawStage(items[0].Key, func(uint8) uint8 { return 2 }))
	require.NoError(t, out.Close())
	out, err = Open(path)
	require.NoError(t, err)
	defer out.Close()

	require.Equal(t, uint8(2), readStage(t, out, items[0].Key))
	require.NoError(t, out.Delete(items[0].Key))
	require.Zero(t, readStage(t, out, items[0].Key))
}

func TestEstagioDeAuditoriaFalhaComOutboxFechado(t *testing.T) {
	out, _ := newTestOutbox(t)
	require.NoError(t, out.db.Close())

	err := out.UpdateRawStage([]byte("key"), func(uint8) uint8 { return 1 })

	require.Error(t, err)
}
