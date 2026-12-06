package worker_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/cnesdata/dumpagent/internal/delta"
	"github.com/cnesdata/dumpagent/internal/manifest"
	"github.com/cnesdata/dumpagent/internal/queue"
	"github.com/cnesdata/dumpagent/internal/upload"
	"github.com/cnesdata/dumpagent/internal/worker"
	"github.com/stretchr/testify/require"
)

type appendFailOutbox struct {
	*queue.Outbox
}

func (o appendFailOutbox) Append(queue.Envelope) error {
	return errors.New("outbox=unavailable")
}

func TestExecutorRawRemoveSpoolQuandoEnvelopeNaoPersiste(t *testing.T) {
	executor, job := newRawExecutor(t), rawJob()
	out := executor.RawOutbox.(*queue.Outbox)
	oldRef := rawPendingRef(job)
	executor.RawOutbox = appendFailOutbox{Outbox: out}

	_, err := executor.RunRaw(context.Background(), &job)
	require.ErrorContains(t, err, "outbox=unavailable")
	entries, readErr := os.ReadDir(executor.RawSpoolDirectory)
	require.NoError(t, readErr)
	require.Empty(t, entries)
	executor.RawOutbox = out
	job.FencingToken++
	_, err = executor.RunRaw(context.Background(), &job)
	require.NoError(t, err)
	_, err = executor.DeltaStore.ResumePendingRef(oldRef)
	require.ErrorIs(t, err, delta.ErrPendingNotFound)
}

func TestMetadataRawContraditoriaFalhaAntesDaExtracao(t *testing.T) {
	cases := []struct {
		name   string
		change func(*worker.Job)
	}{
		{"fonte", func(job *worker.Job) { job.RawRequest.SourceType = manifest.SourceTypeSIHD }},
		{"subtipo", func(job *worker.Job) { job.RawRequest.FileSubtype = "AIH" }},
		{"competencia", func(job *worker.Job) { job.RawRequest.Competencia = "2026-02" }},
		{"formato", func(job *worker.Job) { job.Params.Competencia = "2026--01" }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			executor, job := newRawExecutor(t), rawJob()
			tc.change(&job)
			extractions := 0
			executor.RawExtract = func(context.Context, worker.Job) ([]delta.Row, error) {
				extractions++
				return nil, nil
			}
			_, err := executor.RunRaw(context.Background(), &job)
			require.Error(t, err)
			require.Zero(t, extractions)
			items, err := executor.RawOutbox.Peek(10)
			require.NoError(t, err)
			require.Empty(t, items)
		})
	}
}

func workforceLink(indicator, sus string, hours int64) delta.Row {
	return delta.Row{"CPF": "synthetic", "CNES": "unit", "CBO": "role",
		"TIPO_VINCULO": indicator, "SUS": sus, "CH_TOTAL": hours}
}

func extractRawDelta(t *testing.T, before, after []delta.Row) []delta.Row {
	t.Helper()
	return readRawOperations(t, extractRawDeltaBytes(t, before, after))
}

func extractRawDeltaBytes(t *testing.T, before, after []delta.Row) []byte {
	t.Helper()
	executor, job := newRawExecutor(t), rawJob()
	executor.RawExtract = func(context.Context, worker.Job) ([]delta.Row, error) { return before, nil }
	_, err := executor.RunRaw(context.Background(), &job)
	require.NoError(t, err)
	confirmRawExecutor(t, executor, job)
	job.ID, job.FencingToken = "delta-job", 8
	job.RawRequest.SnapshotMode = manifest.SnapshotModeDelta
	executor.RawExtract = func(context.Context, worker.Job) ([]delta.Row, error) { return after, nil }
	var payload []byte
	executor.RawUploader = rawUploadFunc(func(_ context.Context,
		request upload.RawPutRequest,
	) (int64, error) {
		payload, err = io.ReadAll(request.Body)
		return int64(len(payload)), err
	})
	_, err = executor.RunRaw(context.Background(), &job)
	require.NoError(t, err)
	return payload
}

func TestDeltaComAtualizacaoEInsercaoIndependeDaOrdemDaExtracao(t *testing.T) {
	before := []delta.Row{workforceLink("010101", "S", 20)}
	a, b := workforceLink("010101", "S", 30), workforceLink("010101", "S", 40)
	first := extractRawDeltaBytes(t, before, []delta.Row{a, b})
	second := extractRawDeltaBytes(t, before, []delta.Row{b, a})
	require.True(t, bytes.Equal(first, second), "delta_bytes_dependem_da_ordem=true")
	rows := readRawOperations(t, first)
	require.Len(t, rows, 2)
	operations := map[any]int{}
	var hours []any
	for _, row := range rows {
		operations[row["_op"]]++
		hours = append(hours, row["CH_TOTAL"])
	}
	require.Equal(t, map[any]int{"I": 1, "U": 1}, operations)
	require.ElementsMatch(t, []any{"30", "40"}, hours)
}

func TestDeltaPreservaVinculosCompletosEMultiplicidade(t *testing.T) {
	a, b := workforceLink("010101", "S", 20), workforceLink("020202", "N", 40)
	cases := []struct {
		name          string
		before, after []delta.Row
		operations    []string
	}{
		{"remove_um_vinculo", []delta.Row{a, b}, []delta.Row{a}, []string{"D"}},
		{"muda_um_vinculo", []delta.Row{a, b},
			[]delta.Row{a, workforceLink("020202", "N", 30)}, []string{"U"}},
		{"reordena_vinculos", []delta.Row{a, b}, []delta.Row{b, a}, nil},
		{"remove_vinculo_diferente_so_sus", []delta.Row{a, workforceLink("010101", "N", 20)},
			[]delta.Row{a}, []string{"D"}},
		{"remove_vinculo_diferente_so_indicador", []delta.Row{a, workforceLink("020202", "S", 20)},
			[]delta.Row{a}, []string{"D"}},
		{"reordena_mesma_identidade", []delta.Row{a, workforceLink("010101", "S", 30)},
			[]delta.Row{workforceLink("010101", "S", 30), a}, nil},
		{"remove_duplicata", []delta.Row{a, a}, []delta.Row{a}, []string{"D"}},
		{"adiciona_repetidos", []delta.Row{a}, []delta.Row{a, a, a}, []string{"I", "I"}},
		{"muda_uma_duplicata", []delta.Row{a, a},
			[]delta.Row{a, workforceLink("010101", "S", 30)}, []string{"U"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rows := extractRawDelta(t, tc.before, tc.after)
			require.Len(t, rows, len(tc.operations))
			for index, op := range tc.operations {
				require.Equal(t, op, rows[index]["_op"])
				require.NotNil(t, rows[index]["TIPO_VINCULO"])
				require.NotNil(t, rows[index]["SUS"])
			}
		})
	}
}

type rawManifestClientFunc func(context.Context, queue.Envelope) (worker.RawManifestResponse, error)

func (f rawManifestClientFunc) SendRawManifest(ctx context.Context,
	env queue.Envelope,
) (worker.RawManifestResponse, error) {
	return f(ctx, env)
}

func restartRawExecutor(t *testing.T, executor *worker.JobExecutor) {
	t.Helper()
	directory := filepath.Dir(executor.RawSpoolDirectory)
	require.NoError(t, executor.DeltaStore.Close())
	require.NoError(t, executor.RawOutbox.(*queue.Outbox).Close())
	store, err := delta.Open(filepath.Join(directory, "delta.db"))
	require.NoError(t, err)
	out, err := queue.Open(filepath.Join(directory, "outbox.db"))
	require.NoError(t, err)
	executor.DeltaStore, executor.RawOutbox = store, out
	t.Cleanup(func() { _ = store.Close(); _ = out.Close() })
}

func TestSpoolRetomaBytesOriginaisAposCrashNoPut(t *testing.T) {
	for _, phase := range []string{"antes_put", "durante_put", "apos_put"} {
		t.Run(phase, func(t *testing.T) {
			executor, job := newRawExecutor(t), rawJob()
			executor.RawUploader = rawUploadFunc(func(_ context.Context,
				request upload.RawPutRequest,
			) (int64, error) {
				if phase == "apos_put" {
					return io.Copy(io.Discard, request.Body)
				}
				if phase == "durante_put" {
					_, _ = io.CopyN(io.Discard, request.Body, 4)
				}
				return 0, errors.New("crash=put")
			})
			_, executionErr := executor.RunRaw(context.Background(), &job)
			require.Equal(t, phase != "apos_put", executionErr != nil)
			items, err := executor.RawOutbox.Peek(10)
			require.NoError(t, err)
			require.Len(t, items, 1)
			require.NotEmpty(t, items[0].Envelope.SpoolName)
			path := filepath.Join(executor.RawSpoolDirectory, items[0].Envelope.SpoolName)
			original, err := os.ReadFile(path)
			require.NoError(t, err)
			restartRawExecutor(t, executor)
			verifySpoolReplay(t, executor, original)
			_, err = os.Stat(path)
			require.ErrorIs(t, err, os.ErrNotExist)
		})
	}
}

func verifySpoolReplay(t *testing.T, executor *worker.JobExecutor, original []byte) {
	t.Helper()
	uploaded := false
	client := rawManifestClientFunc(func(_ context.Context,
		env queue.Envelope,
	) (worker.RawManifestResponse, error) {
		require.True(t, uploaded)
		return worker.RawManifestResponse{StatusCode: 200, ManifestSHA256: env.ManifestSHA256}, nil
	})
	drainer := worker.NewRawDrainer(client, executor.DeltaStore)
	drainer.SpoolDirectory = executor.RawSpoolDirectory
	drainer.Uploader = rawUploadFunc(func(_ context.Context,
		request upload.RawPutRequest,
	) (int64, error) {
		body, err := io.ReadAll(request.Body)
		require.NoError(t, err)
		require.Equal(t, original, body)
		uploaded = true
		return int64(len(body)), nil
	})
	require.NoError(t, drainer.Drain(context.Background(), executor.RawOutbox))
	items, err := executor.RawOutbox.Peek(10)
	require.NoError(t, err)
	require.Empty(t, items)
}
