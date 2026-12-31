package worker_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/cnesdata/dumpagent/internal/delta"
	"github.com/cnesdata/dumpagent/internal/manifest"
	"github.com/cnesdata/dumpagent/internal/upload"
	"github.com/cnesdata/dumpagent/internal/worker"
	"github.com/stretchr/testify/require"
)

const syntheticCPF = "00000000191"

func identityRow(cpf, sus any) delta.Row {
	return delta.Row{"CPF": cpf, "CNES": "0000001", "CBO": "225125", "TIPO_VINCULO": "1", "SUS": sus}
}

func extractRows(executor *worker.JobExecutor, rows ...delta.Row) {
	executor.RawExtract = func(context.Context, worker.Job) ([]delta.Row, error) { return rows, nil }
}

func requireDeltaDBSemCPF(t *testing.T, executor *worker.JobExecutor) {
	t.Helper()
	path := filepath.Join(filepath.Dir(executor.RawSpoolDirectory), "delta.db")
	data, err := os.ReadFile(path)
	require.NoError(t, err)
	require.False(t, bytes.Contains(data, []byte(syntheticCPF)), "cpf_em_claro=true")
}

func TestDeltaDBNaoGuardaCPFEmClaro(t *testing.T) {
	executor, job := newRawExecutor(t), rawJob()
	extractRows(executor, identityRow(syntheticCPF, "S"))
	_, err := executor.RunRaw(context.Background(), &job)
	require.NoError(t, err)
	requireDeltaDBSemCPF(t, executor)
	confirmRawExecutor(t, executor, job)
	requireDeltaDBSemCPF(t, executor)
}

func TestDeltaAposReinicioReconheceIdentidadeEReconstroiExclusao(t *testing.T) {
	executor, job := newRawExecutor(t), rawJob()
	kept, removed := identityRow("00000000272", "S"), identityRow(syntheticCPF, nil)
	extractRows(executor, kept, removed)
	_, err := executor.RunRaw(context.Background(), &job)
	require.NoError(t, err)
	confirmRawExecutor(t, executor, job)
	restartRawExecutor(t, executor)

	job.ID, job.FencingToken = "delta-igual", 8
	job.RawRequest.SnapshotMode = manifest.SnapshotModeDelta
	_, err = executor.RunRaw(context.Background(), &job)
	require.NoError(t, err)
	require.Zero(t, job.RowCount)
	confirmRawExecutor(t, executor, job)
	restartRawExecutor(t, executor)

	job.ID, job.FencingToken = "delta-exclusao", 9
	extractRows(executor, kept)
	operations := runRawOperations(t, executor, &job)
	require.Equal(t, []delta.Row{{"_op": "D", "CPF": syntheticCPF, "CNES": "0000001",
		"CBO": "225125", "TIPO_VINCULO": "1"}}, operations)
	requireDeltaDBSemCPF(t, executor)
}

func runRawOperations(t *testing.T, executor *worker.JobExecutor, job *worker.Job) []delta.Row {
	t.Helper()
	var payload []byte
	executor.RawUploader = rawUploadFunc(func(_ context.Context,
		request upload.RawPutRequest,
	) (int64, error) {
		var err error
		payload, err = io.ReadAll(request.Body)
		return int64(len(payload)), err
	})
	_, err := executor.RunRaw(context.Background(), job)
	require.NoError(t, err)
	return readRawOperations(t, payload)
}

const (
	leafElementSize = 16
	sealedHashSize  = 1 + 12 + 32 + 16
)

// Flips one byte of every sealed hash straight in the file, as a bad disk would. A bbolt leaf
// element is flags, pos, ksize and vsize (uint32 each); pos counts from the element itself.
func corrompeHashesNoArquivo(t *testing.T, path string) {
	t.Helper()
	data, err := os.ReadFile(path)
	require.NoError(t, err)
	damaged := 0
	for at := 0; at+leafElementSize <= len(data); at++ {
		field := func(i int) int { return int(binary.NativeEndian.Uint32(data[at+4*i:])) }
		value := at + field(1) + field(2)
		if field(0) != 0 || field(3) != sealedHashSize || value+sealedHashSize > len(data) ||
			data[value] != 1 {
			continue
		}
		data[value+sealedHashSize-1] ^= 1
		damaged++
	}
	require.Positive(t, damaged)
	require.NoError(t, os.WriteFile(path, data, 0o600))
}

func TestFullRecuperaEstadoComRegistroConfirmadoCorrompido(t *testing.T) {
	executor, job := newRawExecutor(t), rawJob()
	extractRows(executor, identityRow("00000000272", "S"), identityRow(syntheticCPF, "S"))
	_, err := executor.RunRaw(context.Background(), &job)
	require.NoError(t, err)
	confirmRawExecutor(t, executor, job)
	require.NoError(t, executor.DeltaStore.Close())
	corrompeHashesNoArquivo(t, filepath.Join(filepath.Dir(executor.RawSpoolDirectory), "delta.db"))
	restartRawExecutor(t, executor)

	job.ID, job.FencingToken = "delta-corrompido", 8
	job.RawRequest.SnapshotMode = manifest.SnapshotModeDelta
	_, err = executor.RunRaw(context.Background(), &job)
	require.ErrorContains(t, err, "delta_record=unauthenticated")

	job.ID, job.FencingToken = "full-novo", 9
	job.RawRequest.SnapshotMode = manifest.SnapshotModeFull
	_, err = executor.RunRaw(context.Background(), &job)
	require.NoError(t, err)
	confirmRawExecutor(t, executor, job)
	committed, err := executor.DeltaStore.GetCommitted(rawPendingRef(job).SourceKey)
	require.NoError(t, err)
	require.Len(t, committed, 2)
}
