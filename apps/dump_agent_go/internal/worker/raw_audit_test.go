package worker

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/cnesdata/dumpagent/internal/audit"
	"github.com/cnesdata/dumpagent/internal/queue"
)

var auditTestKey = []byte("0123456789abcdef0123456789abcdef")

func auditedStages(t *testing.T, dir string) []string {
	t.Helper()
	files, err := filepath.Glob(filepath.Join(dir, "events-*.jsonl"))
	require.NoError(t, err)
	var stages []string
	for _, file := range files {
		content, err := os.ReadFile(file)
		require.NoError(t, err)
		for _, line := range strings.Split(strings.TrimSpace(string(content)), "\n") {
			var event struct {
				Lifecycle string `json:"lifecycle"`
			}
			require.NoError(t, json.Unmarshal([]byte(line), &event))
			stages = append(stages, event.Lifecycle)
		}
	}
	return stages
}

func (f rawDrainFixture) audited(dir string, response RawManifestResponse) *RawDrainer {
	drainer := f.drainer(rawClientFunc(
		func(context.Context, queue.Envelope) (RawManifestResponse, error) { return response, nil }))
	drainer.AuditLogger = audit.New(dir, "machine", "tenant", auditTestKey)
	return drainer
}

func TestDrainAbortaSomenteEmDesfechoTerminalSemCommit(t *testing.T) {
	cases := map[string]func(queue.Envelope) RawManifestResponse{
		"tentativa_obsoleta": func(queue.Envelope) RawManifestResponse {
			return RawManifestResponse{StatusCode: 409, Reason: "job_fence_rejected"}
		},
		"resync_completo": func(env queue.Envelope) RawManifestResponse {
			return RawManifestResponse{StatusCode: 409, ForceFull: true, Reason: "base_missing",
				ManifestSHA256: env.ManifestSHA256}
		},
	}
	for name, response := range cases {
		t.Run(name, func(t *testing.T) {
			f, dir := newRawDrainFixture(t), t.TempDir()

			require.NoError(t, f.audited(dir, response(f.env)).Drain(context.Background(), f.out))

			require.Equal(t, []string{"extracted", "uploaded", "aborted"}, auditedStages(t, dir))
		})
	}
}

func TestDrainRepetidoNaoDuplicaEventosNemAborta(t *testing.T) {
	f, dir := newRawDrainFixture(t), t.TempDir()
	drainer := f.audited(dir, RawManifestResponse{StatusCode: 503})

	for range 3 {
		require.Error(t, drainer.Drain(context.Background(), f.out))
	}

	require.Equal(t, []string{"extracted", "uploaded"}, auditedStages(t, dir))
}

type terminalFailsOnce struct {
	*queue.Outbox
	failed *bool
}

func (o terminalFailsOnce) MarkRawTerminal(key []byte) error {
	if !*o.failed {
		*o.failed = true
		return errors.New("disk=full")
	}
	return o.Outbox.MarkRawTerminal(key)
}

func TestReplayObsoletoAposCommitNaoGravaAborted(t *testing.T) {
	f, dir, failed := newRawDrainFixture(t), t.TempDir(), false
	out := terminalFailsOnce{Outbox: f.out, failed: &failed}
	accepted := RawManifestResponse{StatusCode: 201, ManifestSHA256: strings.Repeat("b", 64)}
	require.Error(t, f.audited(dir, accepted).Drain(context.Background(), out))

	obsolete := RawManifestResponse{StatusCode: 409, Reason: "job_not_leased"}
	require.NoError(t, f.audited(dir, obsolete).Drain(context.Background(), out))

	require.Equal(t, []string{"extracted", "uploaded", "committed"}, auditedStages(t, dir))
}

func TestFalhaDeEscritaDaTrilhaNaoBloqueiaAEntrega(t *testing.T) {
	f, blocked := newRawDrainFixture(t), filepath.Join(t.TempDir(), "arquivo")
	require.NoError(t, os.WriteFile(blocked, []byte("x"), 0o600))
	accepted := RawManifestResponse{StatusCode: 201, ManifestSHA256: strings.Repeat("b", 64)}

	require.NoError(t, f.audited(blocked, accepted).Drain(context.Background(), f.out))

	items, err := f.out.Peek(10)
	require.NoError(t, err)
	require.Empty(t, items)
}

type stageFails struct{ *queue.Outbox }

func (stageFails) UpdateRawStage([]byte, func(uint8) uint8) error {
	return errors.New("disk=full")
}

func TestFalhaDoMarcadorDeEstagioNaoBloqueiaAEntrega(t *testing.T) {
	f := newRawDrainFixture(t)
	accepted := RawManifestResponse{StatusCode: 201, ManifestSHA256: strings.Repeat("b", 64)}
	drainer := f.audited(t.TempDir(), accepted)

	require.NoError(t, drainer.Drain(context.Background(), stageFails{f.out}))

	items, err := f.out.Peek(10)
	require.NoError(t, err)
	require.Empty(t, items)
}

func TestTrilhaNaoRegistraEnvelopeAusenteOuCorrompido(t *testing.T) {
	f, dir := newRawDrainFixture(t), t.TempDir()
	corrupt := f.env
	corrupt.JobID, corrupt.ManifestJSON = "corrupt", []byte("{")
	require.NoError(t, f.out.Append(corrupt))
	exe := &JobExecutor{RawOutbox: f.out,
		AuditLogger: audit.New(dir, "machine", "tenant", auditTestKey)}

	for _, job := range []string{"missing", "corrupt"} {
		ref := f.ref
		ref.JobID = job
		exe.auditRaw(ref, audit.LifecycleExtracted)
	}

	require.Empty(t, auditedStages(t, dir))
}

func TestDrainSemClienteConservaEnvelopeSemDesfechoNaTrilha(t *testing.T) {
	f, dir := newRawDrainFixture(t), t.TempDir()
	drainer := f.drainer(nil)
	drainer.AuditLogger = audit.New(dir, "machine", "tenant", auditTestKey)

	require.EqualError(t, drainer.Drain(context.Background(), f.out), "raw_drainer=unconfigured")

	items, err := f.out.Peek(10)
	require.NoError(t, err)
	require.Len(t, items, 1)
	require.Equal(t, []string{"extracted", "uploaded"}, auditedStages(t, dir))
}
