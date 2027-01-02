package main

import (
	"bytes"
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"io"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/cnesdata/dumpagent/internal/delta"
	"github.com/cnesdata/dumpagent/internal/manifest"
	"github.com/cnesdata/dumpagent/internal/queue"
	"github.com/cnesdata/dumpagent/internal/rawclient"
	"github.com/cnesdata/dumpagent/internal/secrets"
	"github.com/cnesdata/dumpagent/internal/upload"
	"github.com/cnesdata/dumpagent/internal/worker"
	pq "github.com/parquet-go/parquet-go"
	"github.com/stretchr/testify/require"
)

var cnesFirebirdColumns = []string{"CPF_PROF", "COD_CNS", "NOME_PROF", "NO_SOCIAL", "SEXO",
	"DATA_NASC", "COD_CBO", "IND_VINC", "TP_SUS_NAO_SUS", "CARGA_HORARIA_TOTAL",
	"CG_HORAAMB", "CGHORAOUTR", "CGHORAHOSP", "CNES", "NOME_FANTA", "TP_UNID_ID", "CODMUNGEST"}

func expectCnesFirebird(mock sqlmock.Sqlmock, brunoTotal int64) {
	mock.ExpectQuery("SELECT prof.CPF_PROF").WithArgs("354130").WillReturnRows(
		sqlmock.NewRows(cnesFirebirdColumns).
			AddRow("11111111111", "700000000000001", "ANA", "", "F", "1990-01-01", "225125",
				"010101", "S", 40, 20, 15, 5, "0000001", "UBS CENTRO", "02", "354130").
			AddRow("22222222222", "700000000000002", "BRUNO", "BIA", "M", "1985-02-02",
				"515105", "010202", "N", brunoTotal, brunoTotal, 0, 0, "0000001",
				"UBS CENTRO", "02", "354130"))
}

//nolint:misspell // NOME_PROFISSIONAL is a frozen CNES field name.
func canonicalCnesRows(brunoTotal int64) []map[string]any {
	return []map[string]any{
		{"CPF": "11111111111", "CNS": "700000000000001", "NOME_PROFISSIONAL": "ANA",
			"NOME_SOCIAL": "", "SEXO": "F", "CBO": "225125", "CNES": "0000001",
			"TIPO_VINCULO": "010101", "SUS": "S", "CH_TOTAL": int64(40),
			"CH_AMBULATORIAL": int64(20), "CH_OUTRAS": int64(15), "CH_HOSPITALAR": int64(5),
			"ESTABELECIMENTO": "UBS CENTRO", "TIPO_UNIDADE": "02", "FONTE": "LOCAL"},
		{"CPF": "22222222222", "CNS": "700000000000002", "NOME_PROFISSIONAL": "BRUNO",
			"NOME_SOCIAL": "BIA", "SEXO": "M", "CBO": "515105", "CNES": "0000001",
			"TIPO_VINCULO": "010202", "SUS": "N", "CH_TOTAL": brunoTotal,
			"CH_AMBULATORIAL": brunoTotal, "CH_OUTRAS": int64(0), "CH_HOSPITALAR": int64(0),
			"ESTABELECIMENTO": "UBS CENTRO", "TIPO_UNIDADE": "02", "FONTE": "LOCAL"},
	}
}

type rawCapture func(upload.RawPutRequest) (int64, error)

func (f rawCapture) PutRaw(_ context.Context, request upload.RawPutRequest) (int64, error) {
	return f(request)
}

func cnesRawExecutor(t *testing.T, db *sql.DB, payload *[]byte) *worker.JobExecutor {
	t.Helper()
	dir := t.TempDir()
	out, err := queue.Open(filepath.Join(dir, "outbox.db"))
	require.NoError(t, err)
	t.Cleanup(func() { _ = out.Close() })
	store, err := delta.Open(filepath.Join(dir, "delta.db"), secrets.NewStore(dir))
	require.NoError(t, err)
	t.Cleanup(func() { _ = store.Close() })
	return &worker.JobExecutor{DeltaStore: store, RawOutbox: out,
		RawSpoolDirectory: filepath.Join(dir, "spool"), RawExtract: rawCnesExtractor(db),
		RawUploader: rawCapture(func(request upload.RawPutRequest) (int64, error) {
			data, err := io.ReadAll(request.Body)
			*payload = data
			return int64(len(data)), err
		})}
}

func cnesClaimJob(t *testing.T, id string, token uint64, mode string) *worker.Job {
	t.Helper()
	t.Setenv("COD_MUN_IBGE", "")
	job, err := rawJobFromClaim(rawclient.New("https://api.example", nil), "354130",
		rawclient.Claim{JobID: id, AgentID: "agent", SourceType: "CNES_LOCAL",
			FileSubtype: "CNES_VINCULO", Competencia: "2026-01", SnapshotMode: mode,
			FencingToken: token, RawUploadPath: "/api/v1/edge/jobs/" + id + "/raw-object"})
	require.NoError(t, err)
	return job
}

func confirmCnesRaw(t *testing.T, exe *worker.JobExecutor, job *worker.Job) {
	t.Helper()
	items, err := exe.RawOutbox.Peek(10)
	require.NoError(t, err)
	require.Len(t, items, 1)
	var raw manifest.Raw
	require.NoError(t, json.Unmarshal(items[0].Envelope.ManifestJSON, &raw))
	ref := delta.PendingRef{JobID: job.ID, FencingToken: job.FencingToken,
		SourceKey: delta.SourceKey{Source: "cnes", Intent: "profissionais", Competencia: "202601"}}
	require.NoError(t, exe.DeltaStore.ConfirmPending(ref, raw, strings.Repeat("b", 64)))
	require.NoError(t, exe.RawOutbox.Delete(items[0].Key))
}

func decodeRawRows(t *testing.T, payload []byte) []map[string]any {
	t.Helper()
	file, err := pq.OpenFile(bytes.NewReader(payload), int64(len(payload)))
	require.NoError(t, err)
	columns := file.Schema().Columns()
	reader := pq.NewReader(bytes.NewReader(payload))
	defer reader.Close()
	rows := make([]pq.Row, file.NumRows())
	n, err := reader.ReadRows(rows)
	if !errors.Is(err, io.EOF) {
		require.NoError(t, err)
	}
	decoded := make([]map[string]any, n)
	for i, row := range rows[:n] {
		decoded[i] = map[string]any{}
		for _, value := range row {
			decoded[i][columns[value.Column()][0]] = rawCell(value)
		}
	}
	return decoded
}

func rawCell(value pq.Value) any {
	switch {
	case value.IsNull():
		return nil
	case value.Kind() == pq.Int64:
		return value.Int64()
	default:
		return value.String()
	}
}

func TestRawCnesFullGravaValoresDoFirebirdNasColunasCanonicas(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	expectCnesFirebird(mock, 30)
	var payload []byte
	exe := cnesRawExecutor(t, db, &payload)

	_, err = exe.RunRaw(context.Background(), cnesClaimJob(t, "full-job", 7, "FULL"))

	require.NoError(t, err)
	require.Equal(t, canonicalCnesRows(30), decodeRawRows(t, payload))
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestRawCnesDeltaEmiteAlteracaoComIdentidadeDoFirebird(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	expectCnesFirebird(mock, 30)
	expectCnesFirebird(mock, 20)
	var payload []byte
	exe := cnesRawExecutor(t, db, &payload)
	full := cnesClaimJob(t, "full-job", 7, "FULL")
	_, err = exe.RunRaw(context.Background(), full)
	require.NoError(t, err)
	confirmCnesRaw(t, exe, full)

	_, err = exe.RunRaw(context.Background(), cnesClaimJob(t, "delta-job", 8, "DELTA"))

	require.NoError(t, err)
	updated := canonicalCnesRows(20)[1]
	updated["_op"] = "U"
	require.Equal(t, []map[string]any{updated}, decodeRawRows(t, payload))
	require.NoError(t, mock.ExpectationsWereMet())
}

func anaFirebirdWithNull(column string) []driver.Value {
	values := []driver.Value{"11111111111", "700000000000001", "ANA", "", "F", "1990-01-01",
		"225125", "010101", "S", 40, 20, 15, 5, "0000001", "UBS CENTRO", "02", "354130"}
	values[slices.Index(cnesFirebirdColumns, column)] = nil
	return values
}

func TestRawCnesFullMantemLinhaComNuloEmColunaAnulavel(t *testing.T) {
	canonical := map[string]string{"COD_CNS": "CNS", "SEXO": "SEXO", "CNES": "CNES",
		"DATA_NASC": "", "TP_UNID_ID": "TIPO_UNIDADE"}
	for column, rawColumn := range canonical {
		t.Run(column, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			defer db.Close()
			mock.ExpectQuery("SELECT prof.CPF_PROF").WithArgs("354130").WillReturnRows(
				sqlmock.NewRows(cnesFirebirdColumns).AddRow(anaFirebirdWithNull(column)...))
			var payload []byte
			exe := cnesRawExecutor(t, db, &payload)

			_, err = exe.RunRaw(context.Background(), cnesClaimJob(t, "full-job", 7, "FULL"))

			require.NoError(t, err)
			expected := canonicalCnesRows(30)[0]
			if rawColumn != "" {
				expected[rawColumn] = nil
			}
			require.Equal(t, []map[string]any{expected}, decodeRawRows(t, payload))
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

func expectCnesFirebirdAnaSemCnes(mock sqlmock.Sqlmock, brunoTotal int64) {
	mock.ExpectQuery("SELECT prof.CPF_PROF").WithArgs("354130").WillReturnRows(
		sqlmock.NewRows(cnesFirebirdColumns).AddRow(anaFirebirdWithNull("CNES")...).
			AddRow("22222222222", "700000000000002", "BRUNO", "BIA", "M", "1985-02-02",
				"515105", "010202", "N", brunoTotal, brunoTotal, 0, 0, "0000001",
				"UBS CENTRO", "02", "354130"))
}

func TestRawCnesDeltaReconheceIdentidadeComCnesNulo(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	expectCnesFirebirdAnaSemCnes(mock, 30)
	expectCnesFirebirdAnaSemCnes(mock, 20)
	var payload []byte
	exe := cnesRawExecutor(t, db, &payload)
	full := cnesClaimJob(t, "full-job", 7, "FULL")
	_, err = exe.RunRaw(context.Background(), full)
	require.NoError(t, err)
	confirmCnesRaw(t, exe, full)

	_, err = exe.RunRaw(context.Background(), cnesClaimJob(t, "delta-job", 8, "DELTA"))

	require.NoError(t, err)
	updated := canonicalCnesRows(20)[1]
	updated["_op"] = "U"
	require.Equal(t, []map[string]any{updated}, decodeRawRows(t, payload))
	require.NoError(t, mock.ExpectationsWereMet())
}
