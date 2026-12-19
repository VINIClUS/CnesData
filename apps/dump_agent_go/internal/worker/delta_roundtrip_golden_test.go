package worker_test

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"testing"

	"github.com/cnesdata/dumpagent/internal/delta"
	"github.com/cnesdata/dumpagent/internal/manifest"
	"github.com/cnesdata/dumpagent/internal/upload"
	"github.com/cnesdata/dumpagent/internal/worker"
	pq "github.com/parquet-go/parquet-go"
	"github.com/stretchr/testify/require"
)

// -update-delta-golden regrava tests/fixtures/delta_roundtrip/, lido por
// tests/differential/test_delta_roundtrip_golden.py (o Python reconstrói S1 a partir de S0+delta).
var updateDeltaGolden = flag.Bool("update-delta-golden", false,
	"regrava o golden delta cross-language")

var deltaGoldenDir = filepath.Join("..", "..", "..", "..", "tests", "fixtures", "delta_roundtrip")

const deltaGoldenUpdate = "rode go test ./internal/worker -update-delta-golden"

type deltaScenario struct {
	name   string
	s0, s1 []delta.Row
}

//nolint:misspell // NOME_PROFISSIONAL is a frozen CNES field name.
func goldenProfessional(seq string, vinculo string, total int64) delta.Row {
	return delta.Row{"CPF": "90000000" + seq, "CNS": "999000000000" + seq,
		"NOME_PROFISSIONAL": "PROFISSIONAL TESTE " + seq, "NOME_SOCIAL": nil, "SEXO": "F",
		"CBO": "225125", "CNES": "0000001", "TIPO_VINCULO": vinculo, "SUS": "S",
		"CH_TOTAL": total, "CH_AMBULATORIAL": total, "CH_OUTRAS": int64(0),
		"CH_HOSPITALAR": int64(0), "FONTE": "LOCAL"}
}

func withoutCNS(row delta.Row) delta.Row {
	clone := maps.Clone(row)
	clone["CNS"] = nil
	return clone
}

func deltaScenarios() []deltaScenario {
	kept, updated := goldenProfessional("001", "1", 40), goldenProfessional("002", "1", 40)
	removed, moved := goldenProfessional("003", "1", 40), goldenProfessional("004", "1", 40)
	return []deltaScenario{
		{name: "upsert", s0: []delta.Row{kept, updated},
			s1: []delta.Row{kept, goldenProfessional("002", "1", 20),
				goldenProfessional("005", "1", 30)}},
		{name: "delete_sem_cns", s0: []delta.Row{kept, withoutCNS(removed)},
			s1: []delta.Row{kept}},
		{name: "delete", s0: []delta.Row{kept, removed, moved},
			s1: []delta.Row{kept, goldenProfessional("004", "2", 40)}},
		{name: "insert_segunda_ocorrencia", s0: []delta.Row{kept, updated},
			s1: []delta.Row{kept, goldenProfessional("001", "1", 20), updated}},
		{name: "multiconjunto_fora_do_delta",
			s0: []delta.Row{kept, goldenProfessional("001", "1", 20), updated},
			s1: []delta.Row{kept, goldenProfessional("001", "1", 20),
				goldenProfessional("002", "1", 20)}},
	}
}

func captureRawPayload(t *testing.T, executor *worker.JobExecutor, job *worker.Job,
	rows []delta.Row,
) []byte {
	t.Helper()
	var payload []byte
	executor.RawExtract = func(context.Context, worker.Job) ([]delta.Row, error) {
		return rows, nil
	}
	executor.RawUploader = rawUploadFunc(func(_ context.Context,
		request upload.RawPutRequest,
	) (int64, error) {
		var err error
		payload, err = io.ReadAll(request.Body)
		return int64(len(payload)), err
	})
	_, err := executor.RunRaw(context.Background(), job)
	require.NoError(t, err)
	require.NotEmpty(t, payload)
	return payload
}

func generateDeltaGolden(t *testing.T, scenario deltaScenario) map[string][]byte {
	t.Helper()
	executor, job := newRawExecutor(t), rawJob()
	s0 := captureRawPayload(t, executor, &job, scenario.s0)
	confirmRawExecutor(t, executor, job)
	job.ID, job.FencingToken = "delta-job", 8
	job.RawRequest.SnapshotMode = manifest.SnapshotModeDelta
	changes := captureRawPayload(t, executor, &job, scenario.s1)
	fresh, fullJob := newRawExecutor(t), rawJob()
	s1 := captureRawPayload(t, fresh, &fullJob, scenario.s1)
	return map[string][]byte{"s0.parquet": s0, "delta.parquet": changes, "s1.parquet": s1}
}

func goldenValue(value pq.Value) string {
	if value.IsNull() {
		return fmt.Sprintf("%d=null", value.Column())
	}
	return fmt.Sprintf("%d=%s:%s", value.Column(), value.Kind(), value.String())
}

func decodeGoldenParquet(t *testing.T, payload []byte) (string, [][]string) {
	t.Helper()
	file, err := pq.OpenFile(bytes.NewReader(payload), int64(len(payload)))
	require.NoError(t, err)
	reader := pq.NewReader(bytes.NewReader(payload))
	defer reader.Close()
	rows := make([]pq.Row, file.NumRows())
	n, err := reader.ReadRows(rows)
	if !errors.Is(err, io.EOF) {
		require.NoError(t, err)
	}
	require.Equal(t, len(rows), n)
	decoded := make([][]string, n)
	for i, row := range rows {
		for _, value := range row {
			decoded[i] = append(decoded[i], goldenValue(value))
		}
	}
	return file.Schema().String(), decoded
}

func assertDeltaGolden(t *testing.T, path string, payload []byte) {
	t.Helper()
	golden, err := os.ReadFile(path)
	require.NoError(t, err, deltaGoldenUpdate)
	goldenSchema, goldenRows := decodeGoldenParquet(t, golden)
	schema, rows := decodeGoldenParquet(t, payload)
	require.Equal(t, goldenSchema, schema, "schema de %s divergiu do golden; %s",
		path, deltaGoldenUpdate)
	require.Equal(t, goldenRows, rows, "%s divergiu do golden; %s", path, deltaGoldenUpdate)
}

func TestDeltaRoundtripGoldenCrossLanguage(t *testing.T) {
	for _, scenario := range deltaScenarios() {
		t.Run(scenario.name, func(t *testing.T) {
			for name, payload := range generateDeltaGolden(t, scenario) {
				path := filepath.Join(deltaGoldenDir, scenario.name, name)
				if *updateDeltaGolden {
					require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o755))
					require.NoError(t, os.WriteFile(path, payload, 0o644))
					continue
				}
				assertDeltaGolden(t, path, payload)
			}
		})
	}
}
