package worker_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/cnesdata/dumpagent/internal/delta"
	"github.com/cnesdata/dumpagent/internal/extractor"
	"github.com/cnesdata/dumpagent/internal/manifest"
	"github.com/cnesdata/dumpagent/internal/upload"
	"github.com/cnesdata/dumpagent/internal/worker"
	pq "github.com/parquet-go/parquet-go"
	"github.com/stretchr/testify/require"
)

// -update-delta-golden regrava tests/fixtures/delta_roundtrip/, lido por
// tests/differential/test_delta_roundtrip_golden.py (o Python reconstrói S1 a partir de S0+delta
// e confere cada snapshot contra as linhas Firebird de origem em *.firebird.json).
var updateDeltaGolden = flag.Bool("update-delta-golden", false,
	"regrava o golden delta cross-language")

var deltaGoldenDir = filepath.Join("..", "..", "..", "..", "tests", "fixtures", "delta_roundtrip")

const deltaGoldenUpdate = "rode go test ./internal/worker -update-delta-golden"

type deltaScenario struct {
	name   string
	s0, s1 []extractor.CnesProfissionalRow
}

//nolint:misspell // PROFISSIONAL is Portuguese fixture text.
func goldenProfessional(seq, vinculo string, total int64) extractor.CnesProfissionalRow {
	return extractor.CnesProfissionalRow{CPFProf: "90000000" + seq,
		CodCNS: new("999000000000" + seq), NomeProf: "PROFISSIONAL TESTE " + seq, Sexo: new("F"),
		DataNasc: new("1990-01-01"), CodCBO: "225125", IndVinc: vinculo, TPSUSNaoSUS: "S",
		CargaHorariaTotal: total, CGHoraAmb: total - 10, CGHoraOutr: 6, CGHoraHosp: 4,
		CNES: new("0000001"), NomeFanta: "UBS TESTE", TPUnidID: new("02"), CodMunGest: "354130"}
}

func withoutCNS(row extractor.CnesProfissionalRow) extractor.CnesProfissionalRow {
	row.CodCNS = nil
	return row
}

func withoutCNES(row extractor.CnesProfissionalRow) extractor.CnesProfissionalRow {
	row.CNES = nil
	return row
}

func deltaScenarios() []deltaScenario {
	kept, updated := goldenProfessional("001", "010101", 40), goldenProfessional("002", "010101", 40)
	removed, moved := goldenProfessional("003", "010101", 40), goldenProfessional("004", "010101", 40)
	return []deltaScenario{
		{name: "upsert", s0: []extractor.CnesProfissionalRow{kept, updated},
			s1: []extractor.CnesProfissionalRow{kept, goldenProfessional("002", "010101", 20),
				goldenProfessional("005", "010101", 30)}},
		{name: "delete_sem_cns", s0: []extractor.CnesProfissionalRow{kept, withoutCNS(removed)},
			s1: []extractor.CnesProfissionalRow{kept}},
		{name: "identidade_sem_cnes", s0: []extractor.CnesProfissionalRow{kept,
			withoutCNES(updated), withoutCNES(removed)},
			s1: []extractor.CnesProfissionalRow{kept,
				withoutCNES(goldenProfessional("002", "010101", 20))}},
		{name: "delete", s0: []extractor.CnesProfissionalRow{kept, removed, moved},
			s1: []extractor.CnesProfissionalRow{kept, goldenProfessional("004", "010202", 40)}},
		{name: "insert_segunda_ocorrencia", s0: []extractor.CnesProfissionalRow{kept, updated},
			s1: []extractor.CnesProfissionalRow{kept, goldenProfessional("001", "010101", 20),
				updated}},
		{name: "multiconjunto_fora_do_delta", s0: []extractor.CnesProfissionalRow{kept,
			goldenProfessional("001", "010101", 20), updated},
			s1: []extractor.CnesProfissionalRow{kept, goldenProfessional("001", "010101", 20),
				goldenProfessional("002", "010101", 20)}},
		identityFormatScenario(),
		nullBlankScenario(),
		establishmentScenario(),
	}
}

func firebirdGolden(t *testing.T, rows []extractor.CnesProfissionalRow) []byte {
	t.Helper()
	source := make([]delta.Row, len(rows))
	for i, row := range rows {
		source[i] = row.ToRow()
	}
	data, err := json.MarshalIndent(source, "", "  ")
	require.NoError(t, err)
	return append(data, '\n')
}

func captureRawPayload(t *testing.T, executor *worker.JobExecutor, job *worker.Job,
	rows []extractor.CnesProfissionalRow,
) []byte {
	t.Helper()
	var payload []byte
	executor.RawExtract = func(context.Context, worker.Job) ([]delta.Row, error) {
		raw := make([]delta.Row, len(rows))
		for i, row := range rows {
			raw[i] = worker.CnesRawRow(row)
		}
		return raw, nil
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
	return map[string][]byte{"s0.parquet": s0, "delta.parquet": changes, "s1.parquet": s1,
		"s0.firebird.json": firebirdGolden(t, scenario.s0),
		"s1.firebird.json": firebirdGolden(t, scenario.s1)}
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
	if filepath.Ext(path) == ".json" {
		require.JSONEq(t, string(golden), string(payload), "%s divergiu do golden; %s",
			path, deltaGoldenUpdate)
		return
	}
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
