package delta

import (
	"strings"
	"testing"
	"time"

	"github.com/cnesdata/dumpagent/internal/manifest"
	"github.com/stretchr/testify/require"
)

func TestConfirmacaoAceitaSnapshotDoProprioFence(t *testing.T) {
	s := abreStore(t)
	ref := referenciaPendente("full", 2)
	pendenteComLinha(t, s, ref)
	raw := manifestoFull(ref.JobID)
	raw.SnapshotID = "full-f2"
	hash := strings.Repeat("a", 64)

	require.NoError(t, s.ConfirmPending(ref, raw, hash))
	require.NoError(t, s.ConfirmPending(ref, raw, hash))

	snapshot, sequence, _, _, ok, err := s.ChainHead(ref.SourceKey)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, "full-f2", snapshot)
	require.Equal(t, uint32(1), sequence)
}

func TestConfirmacaoRecusaSnapshotDeOutroFenceOuJob(t *testing.T) {
	for _, snapshot := range []string{"full-f1", "full-f3", "full-f02", "full-f", "outro-f2", ""} {
		t.Run(snapshot, func(t *testing.T) {
			s := abreStore(t)
			ref := referenciaPendente("full", 2)
			pendenteComLinha(t, s, ref)
			raw := manifestoFull(ref.JobID)
			raw.SnapshotID = snapshot

			err := s.ConfirmPending(ref, raw, strings.Repeat("a", 64))

			require.EqualError(t, err, "confirmation_identity=invalid")
			_, _, _, _, ok, err := s.ChainHead(ref.SourceKey)
			require.NoError(t, err)
			require.False(t, ok)
			_, err = s.ResumePendingRef(ref)
			require.NoError(t, err)
		})
	}
}

func TestDeltaEncadeiaEmBaseConfirmadaComFence(t *testing.T) {
	s := abreStore(t)
	full := referenciaPendente("full", 2)
	pendenteComLinha(t, s, full)
	raw := manifestoFull(full.JobID)
	raw.SnapshotID = "full-f2"
	require.NoError(t, s.ConfirmPending(full, raw, strings.Repeat("a", 64)))
	ref := referenciaPendente("delta", 3)
	pendenteComLinha(t, s, ref)
	next := manifestoFull(ref.JobID)
	next.SnapshotID, next.SnapshotMode, next.Sequence = "delta-f3", manifest.SnapshotModeDelta, 2
	base, previous := "full-f2", strings.Repeat("a", 64)
	next.BaseSnapshotID, next.PreviousManifestSHA256 = &base, &previous
	next.CreatedAt = next.CreatedAt.Add(time.Hour)

	require.NoError(t, s.ConfirmPending(ref, next, strings.Repeat("b", 64)))

	snapshot, sequence, hash, _, _, err := s.ChainHead(ref.SourceKey)
	require.NoError(t, err)
	require.Equal(t, "full-f2", snapshot)
	require.Equal(t, uint32(2), sequence)
	require.Equal(t, strings.Repeat("b", 64), hash)
}

func pendenteComLinha(t *testing.T, s *Store, ref PendingRef) {
	t.Helper()
	pending, err := s.BeginPendingRef(ref)
	require.NoError(t, err)
	require.NoError(t, pending.Replace(map[string][32]byte{"pk": {1}}))
}
