package worker

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/cnesdata/dumpagent/internal/delta"
	"github.com/cnesdata/dumpagent/internal/extractor"
	"github.com/cnesdata/dumpagent/internal/manifest"
	"github.com/cnesdata/dumpagent/internal/obs"
	"github.com/cnesdata/dumpagent/internal/queue"
	"github.com/cnesdata/dumpagent/internal/secrets"
	"github.com/cnesdata/dumpagent/internal/upload"
	"github.com/cnesdata/dumpagent/internal/writer"
	"github.com/stretchr/testify/require"
)

func newFixtureSpool(t *testing.T) (string, upload.RawSpool) {
	t.Helper()
	directory := t.TempDir()
	spool, err := upload.PrepareRawSpool(context.Background(), directory, func(dst io.Writer) error {
		return writer.WriteRawFullParquet(dst, []delta.Row{{"CPF": "fixture"}})
	})
	require.NoError(t, err)
	return directory, spool
}

type fixtureRawUploader struct{}

func (fixtureRawUploader) PutRaw(_ context.Context, request upload.RawPutRequest) (int64, error) {
	return io.Copy(io.Discard, request.Body)
}

func (f rawDrainFixture) drainer(client RawManifestClient) *RawDrainer {
	drainer := NewRawDrainer(client, f.store)
	drainer.SpoolDirectory, drainer.Uploader = f.spoolDirectory, fixtureRawUploader{}
	return drainer
}

func TestFenceObsoletoDescartaSomenteTentativaAntiga(t *testing.T) {
	f := newRawDrainFixture(t)
	client := rawClientFunc(func(context.Context, queue.Envelope) (RawManifestResponse, error) {
		return RawManifestResponse{StatusCode: 409, Reason: "job_fence_rejected"}, nil
	})

	require.NoError(t, f.drainer(client).Drain(context.Background(), f.out))
	items, err := f.out.Peek(10)
	require.NoError(t, err)
	require.Empty(t, items)
	require.NoFileExists(t, filepath.Join(f.spoolDirectory, f.env.SpoolName))
}

func TestManifestoComJobSemLeaseDescartaTentativaObsoleta(t *testing.T) {
	f := newRawDrainFixture(t)
	client := rawClientFunc(func(context.Context, queue.Envelope) (RawManifestResponse, error) {
		return RawManifestResponse{StatusCode: 409, Reason: "job_not_leased"}, nil
	})

	require.NoError(t, f.drainer(client).Drain(context.Background(), f.out))
	items, err := f.out.Peek(10)
	require.NoError(t, err)
	require.Empty(t, items)
	require.NoFileExists(t, filepath.Join(f.spoolDirectory, f.env.SpoolName))
}

type notLeasedUploader struct{}

func (notLeasedUploader) PutRaw(context.Context, upload.RawPutRequest) (int64, error) {
	return 0, &obs.HTTPError{StatusCode: 409, Body: `{"detail":"job_not_leased"}`}
}

func TestUploadComJobSemLeaseDescartaTentativaSemEnviarManifesto(t *testing.T) {
	f := newRawDrainFixture(t)
	client := rawClientFunc(func(context.Context, queue.Envelope) (RawManifestResponse, error) {
		t.Error("manifesto_enviado_apos_upload_obsoleto=true")
		return RawManifestResponse{}, nil
	})
	drainer := f.drainer(client)
	drainer.Uploader = notLeasedUploader{}

	require.NoError(t, drainer.Drain(context.Background(), f.out))
	items, err := f.out.Peek(10)
	require.NoError(t, err)
	require.Empty(t, items)
	require.NoFileExists(t, filepath.Join(f.spoolDirectory, f.env.SpoolName))
}

func TestSpoolAusenteSemReciboNaoRegistraManifesto(t *testing.T) {
	f := newRawDrainFixture(t)
	require.NoError(t, upload.RemoveRawSpool(f.spoolDirectory, f.env.SpoolName))
	client := rawClientFunc(func(context.Context, queue.Envelope) (RawManifestResponse, error) {
		t.Error("manifesto_enviado_sem_spool=true")
		return RawManifestResponse{}, nil
	})
	require.Error(t, f.drainer(client).Drain(context.Background(), f.out))
	items, err := f.out.Peek(10)
	require.NoError(t, err)
	require.Len(t, items, 1)
	require.NoError(t, f.store.ConfirmPending(f.ref, f.raw, strings.Repeat("b", 64)))
}

type cleanupFailureOutbox struct {
	*queue.Outbox
	path string
}

func (o cleanupFailureOutbox) MarkRawTerminal(key []byte) error {
	if err := o.Outbox.MarkRawTerminal(key); err != nil {
		return err
	}
	if err := os.Rename(o.path, o.path+".retained"); err != nil {
		return err
	}
	if err := os.Mkdir(o.path, 0o700); err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(o.path, "busy"), []byte("busy"), 0o600)
}

func TestFalhaNaLimpezaRetomaSoLimpezaAposReinicio(t *testing.T) {
	f := newRawDrainFixture(t)
	path := filepath.Join(f.spoolDirectory, f.env.SpoolName)
	calls := 0
	client := rawClientFunc(func(context.Context, queue.Envelope) (RawManifestResponse, error) {
		calls++
		return RawManifestResponse{StatusCode: 200, ManifestSHA256: f.env.ManifestSHA256}, nil
	})
	out := cleanupFailureOutbox{Outbox: f.out, path: path}
	require.Error(t, f.drainer(client).Drain(context.Background(), out))
	items, err := f.out.Peek(10)
	require.NoError(t, err)
	require.Len(t, items, 1)
	terminal, err := f.out.RawTerminal(items[0].Key)
	require.NoError(t, err)
	require.True(t, terminal)
	require.FileExists(t, path+".retained")
	require.NoError(t, os.Remove(filepath.Join(path, "busy")))
	require.NoError(t, os.Remove(path))
	require.NoError(t, os.Rename(path+".retained", path))
	reopenRawFixture(t, &f)
	drainer := f.drainer(client)
	drainer.Uploader = nil
	require.NoError(t, drainer.Drain(context.Background(), f.out))
	require.Equal(t, 1, calls)
	_, err = os.Stat(path)
	require.ErrorIs(t, err, os.ErrNotExist)
	items, err = f.out.Peek(10)
	require.NoError(t, err)
	require.Empty(t, items)
}

type failingEnvelopeStore struct {
	*queue.Outbox
	onDelete func() error
	onAppend func(queue.Envelope) error
}

func (f failingEnvelopeStore) Delete(keys ...[]byte) error {
	if f.onDelete != nil {
		if err := f.onDelete(); err != nil {
			return err
		}
	}
	return f.Outbox.Delete(keys...)
}

func (f failingEnvelopeStore) Append(env queue.Envelope) error {
	if f.onAppend != nil {
		if err := f.onAppend(env); err != nil {
			return err
		}
	}
	return f.Outbox.Append(env)
}

func TestCrashAposAckSoApagaEnvelopeAposPersistirEstado(t *testing.T) {
	for _, status := range []int{201, 409} {
		t.Run(httpStatusName(status), func(t *testing.T) {
			f := newRawDrainFixture(t)
			client := rawClientFunc(func(context.Context, queue.Envelope) (RawManifestResponse, error) {
				response := RawManifestResponse{StatusCode: status, ManifestSHA256: f.env.ManifestSHA256}
				if status == 409 {
					response.ForceFull, response.Reason = true, "base_missing"
				}
				return response, nil
			})
			out := failingEnvelopeStore{Outbox: f.out, onDelete: func() error {
				_, forced, err := f.store.ForceFull(f.ref.SourceKey)
				require.NoError(t, err)
				require.Equal(t, status == 409, forced)
				_, _, hash, _, _, err := f.store.ChainHead(f.ref.SourceKey)
				require.NoError(t, err)
				if status == 201 {
					require.Equal(t, f.env.ManifestSHA256, hash)
				}
				return errors.New("disk=unavailable")
			}}
			drainer := f.drainer(client)
			require.Error(t, drainer.Drain(context.Background(), out))
			items, err := f.out.Peek(10)
			require.NoError(t, err)
			require.Len(t, items, 1)
			require.NoError(t, drainer.Drain(context.Background(), f.out))
			items, err = f.out.Peek(10)
			require.NoError(t, err)
			require.Empty(t, items)
		})
	}
}

func httpStatusName(status int) string {
	if status == 409 {
		return "resync"
	}
	return "sucesso"
}

func TestCrashAntesDoEnvelopeRetomaPendenteDuravel(t *testing.T) {
	f := newRawDrainFixture(t)
	ref := f.ref
	ref.JobID = "orphan"
	stageRawHashes(t, f.store, ref, map[string][32]byte{"partial": {9}})
	executor := &JobExecutor{DeltaStore: f.store, RawOutbox: f.out}
	cycle := rawCycle{ref: ref, hashes: map[string][32]byte{"complete": {8}}}
	raw := f.raw
	raw.ManifestID, raw.SnapshotID = ref.JobID, ref.JobID
	raw.ObjectKey = "raw/tenant/CNES_LOCAL/2026-01/orphan/data.parquet"
	require.NoError(t, executor.enqueueRaw(cycle, raw))
	require.NoError(t, f.store.ConfirmPending(ref, raw, strings.Repeat("d", 64)))
	got, err := f.store.GetCommitted(ref.SourceKey)
	require.NoError(t, err)
	require.Equal(t, map[string][32]byte{"complete": {8}}, got)
}

func TestRunRawConvertePanicDaExtracaoEmErroDoJob(t *testing.T) {
	f := newRawDrainFixture(t)
	job := Job{ID: "panic-job", TenantID: f.raw.TenantID, FencingToken: 9,
		UploadURL: "https://object.invalid", Params: extractor.ExtractionParams{
			Intent: extractor.IntentCnesProfissionais, Competencia: "202601"},
		RawRequest: &manifest.BuildRequest{SourceType: f.raw.SourceType,
			FileSubtype: f.raw.FileSubtype, Competencia: f.raw.Competencia,
			AgentID: f.raw.AgentID, AgentVersion: f.raw.AgentVersion,
			SchemaVersion: f.raw.SchemaVersion, SnapshotMode: manifest.SnapshotModeFull,
			CreatedAt: f.raw.CreatedAt}}
	executor := &JobExecutor{DeltaStore: f.store, RawOutbox: f.out,
		RawSpoolDirectory: f.spoolDirectory, RawUploader: fixtureRawUploader{},
		RawExtract: func(context.Context, Job) ([]delta.Row, error) { panic("extract") }}
	_, err := executor.RunRaw(context.Background(), &job)
	require.ErrorContains(t, err, "panic in RunRaw")
}

func TestRetryComEnvelopeNaoSobrescreveFingerprintsPendentes(t *testing.T) {
	f := newRawDrainFixture(t)
	executor := &JobExecutor{DeltaStore: f.store, RawOutbox: f.out}
	cycle := rawCycle{ref: f.ref, hashes: map[string][32]byte{"changed": {9}}}
	cycle.spoolName, cycle.uploadURL = f.env.SpoolName, f.env.UploadURL
	before, err := f.out.Peek(10)
	require.NoError(t, err)
	require.NoError(t, executor.enqueueRaw(cycle, f.raw))
	changed := f.raw
	changed.SizeBytes++
	require.Error(t, executor.enqueueRaw(cycle, changed))
	after, err := f.out.Peek(10)
	require.NoError(t, err)
	require.Equal(t, before, after)
	require.NoError(t, f.store.ConfirmPending(f.ref, f.raw, strings.Repeat("d", 64)))
	got, err := f.store.GetCommitted(f.ref.SourceKey)
	require.NoError(t, err)
	require.Equal(t, map[string][32]byte{"new": {2}}, got)
}

func TestPendenteCompletoExisteAntesDePersistirEnvelope(t *testing.T) {
	f := newRawDrainFixture(t)
	ref := f.ref
	ref.JobID = "next-job"
	raw := f.raw
	raw.ManifestID, raw.SnapshotID = ref.JobID, ref.JobID
	raw.ObjectKey = "raw/tenant/CNES_LOCAL/2026-01/next-job/data.parquet"
	out := failingEnvelopeStore{Outbox: f.out, onAppend: func(queue.Envelope) error {
		require.NoError(t, f.store.ConfirmPending(ref, raw, strings.Repeat("d", 64)))
		got, err := f.store.GetCommitted(ref.SourceKey)
		require.NoError(t, err)
		require.Equal(t, map[string][32]byte{"complete": {8}}, got)
		return errors.New("disk=full")
	}}
	executor := &JobExecutor{DeltaStore: f.store, RawOutbox: out}
	cycle := rawCycle{ref: ref, hashes: map[string][32]byte{"complete": {8}}}
	require.Error(t, executor.enqueueRaw(cycle, raw))
}

func captureLogs(t *testing.T) *bytes.Buffer {
	t.Helper()
	var buf bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, nil)))
	t.Cleanup(func() { slog.SetDefault(prev) })
	return &buf
}

func appendLegacyEnvelopes(t *testing.T, out *queue.Outbox) {
	t.Helper()
	require.NoError(t, out.Append(queue.Envelope{Type: queue.EnvelopeType("complete"),
		JobUUID: "legado-ok", EnqueuedAt: time.Now()}))
	require.NoError(t, out.Append(queue.Envelope{Type: queue.EnvelopeType("fail"),
		JobUUID: "legado-falha", EnqueuedAt: time.Now()}))
}

func TestDrainerRawDescartaEnvelopesLegadosEEntregaRaw(t *testing.T) {
	f := newRawDrainFixture(t)
	items, err := f.out.Peek(10)
	require.NoError(t, err)
	require.NoError(t, f.out.Delete(items[0].Key))
	appendLegacyEnvelopes(t, f.out)
	require.NoError(t, f.out.Append(f.env))
	logs := captureLogs(t)
	sent := 0
	client := rawClientFunc(func(context.Context, queue.Envelope) (RawManifestResponse, error) {
		sent++
		return RawManifestResponse{StatusCode: 201, ManifestSHA256: strings.Repeat("b", 64)}, nil
	})
	require.NoError(t, f.drainer(client).Drain(context.Background(), f.out))
	require.Equal(t, 1, sent)
	remaining, err := f.out.Peek(10)
	require.NoError(t, err)
	require.Empty(t, remaining)
	logged := logs.String()
	require.Contains(t, logged, "outbox_legacy_envelope_discarded")
	require.Contains(t, logged, "job_uuid=legado-ok")
	require.Contains(t, logged, "type=fail")
	require.Contains(t, logged, "job_uuid=legado-falha")
}

func TestDrainerRawDescartaFilaSoLegadaSemChamarCliente(t *testing.T) {
	out := newOutbox(t)
	appendLegacyEnvelopes(t, out)
	client := rawClientFunc(func(context.Context, queue.Envelope) (RawManifestResponse, error) {
		t.Fatal("cliente chamado para envelope legado")
		return RawManifestResponse{}, nil
	})
	require.NoError(t, NewRawDrainer(client, nil).Drain(context.Background(), out))
	remaining, err := out.Peek(10)
	require.NoError(t, err)
	require.Empty(t, remaining)
}

func TestDrainerRawPreservaEnvelopeLegadoQuandoExclusaoFalha(t *testing.T) {
	out := newOutbox(t)
	appendLegacyEnvelopes(t, out)
	logs := captureLogs(t)
	store := failingEnvelopeStore{Outbox: out, onDelete: func() error {
		return errors.New("disk=full")
	}}
	err := NewRawDrainer(nil, nil).Drain(context.Background(), store)
	require.ErrorContains(t, err, "disk=full")
	remaining, err := out.Peek(10)
	require.NoError(t, err)
	require.Len(t, remaining, 2)
	require.NotContains(t, logs.String(), "outbox_legacy_envelope_discarded")
}

func reopenRawFixture(t *testing.T, f *rawDrainFixture) {
	t.Helper()
	_ = f.store.Close()
	require.NoError(t, f.out.Close())
	store, err := delta.Open(f.storePath, secrets.NewStore(filepath.Dir(f.storePath)))
	require.NoError(t, err)
	out, err := queue.Open(f.outPath)
	require.NoError(t, err)
	f.store, f.out = store, out
	t.Cleanup(func() { _ = store.Close(); _ = out.Close() })
}

func TestReinicioConvergeEmCadaFronteiraDuravel(t *testing.T) {
	for _, phase := range []string{"pendente", "envelope", "ack", "commit", "delete", "resync"} {
		t.Run(phase, func(t *testing.T) {
			f := newRawDrainFixture(t)
			items, err := f.out.Peek(10)
			require.NoError(t, err)
			simulateRawCrash(t, &f, phase)
			reopenRawFixture(t, &f)
			if phase == "pendente" {
				executor := JobExecutor{DeltaStore: f.store, RawOutbox: f.out}
				require.NoError(t, executor.enqueueRaw(rawCycle{ref: f.ref,
					hashes: map[string][32]byte{"new": {2}}, spoolName: f.env.SpoolName,
					uploadURL: f.env.UploadURL}, f.raw))
			}
			client := rawClientFunc(func(_ context.Context,
				env queue.Envelope,
			) (RawManifestResponse, error) {
				require.Equal(t, items[0].Envelope.ManifestJSON, env.ManifestJSON)
				response := RawManifestResponse{StatusCode: 200, ManifestSHA256: f.env.ManifestSHA256}
				if phase == "resync" {
					response.StatusCode, response.ForceFull, response.Reason = 409, true, "base_missing"
				}
				return response, nil
			})
			require.NoError(t, f.drainer(client).Drain(context.Background(), f.out))
			remaining, err := f.out.Peek(10)
			require.NoError(t, err)
			require.Empty(t, remaining)
			committed, err := f.store.GetCommitted(f.ref.SourceKey)
			require.NoError(t, err)
			if phase == "resync" {
				require.Equal(t, map[string][32]byte{"old": {1}}, committed)
			} else {
				require.Equal(t, map[string][32]byte{"new": {2}}, committed)
			}
		})
	}
}

func simulateRawCrash(t *testing.T, f *rawDrainFixture, phase string) {
	t.Helper()
	items, err := f.out.Peek(10)
	require.NoError(t, err)
	if phase == "resync" {
		require.NoError(t, f.store.RequireFull(f.ref, "base_missing"))
	}
	if phase == "commit" || phase == "delete" {
		require.NoError(t, f.store.ConfirmPending(f.ref, f.raw, f.env.ManifestSHA256))
	}
	if phase == "delete" || phase == "pendente" {
		require.NoError(t, f.out.Delete(items[0].Key))
	}
	if phase == "ack" {
		client := rawClientFunc(func(context.Context, queue.Envelope) (RawManifestResponse, error) {
			require.NoError(t, f.store.Close())
			return RawManifestResponse{StatusCode: 200, ManifestSHA256: f.env.ManifestSHA256}, nil
		})
		require.Error(t, f.drainer(client).Drain(context.Background(), f.out))
	}
}

func newOutbox(t *testing.T) *queue.Outbox {
	t.Helper()
	ob, err := queue.Open(filepath.Join(t.TempDir(), "ob.db"))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = ob.Close() })
	return ob
}

func TestDrainerRawContextoCanceladoNaoDescartaEnvelopes(t *testing.T) {
	out := newOutbox(t)
	appendLegacyEnvelopes(t, out)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	require.ErrorIs(t, NewRawDrainer(nil, nil).Drain(ctx, out), context.Canceled)
	remaining, err := out.Peek(10)
	require.NoError(t, err)
	require.Len(t, remaining, 2)
}
