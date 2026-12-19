package worker_test

import (
	"bytes"
	"compress/gzip"
	"context"
	"database/sql"
	"errors"
	"io"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/cnesdata/dumpagent/internal/delta"
	"github.com/cnesdata/dumpagent/internal/extractor"
	"github.com/cnesdata/dumpagent/internal/worker"
	pq "github.com/parquet-go/parquet-go"
	"github.com/stretchr/testify/require"
)

type captureUploader struct{ body []byte }

func (c *captureUploader) Put(
	_ context.Context, _ string, body io.Reader, _ string,
) (int64, error) {
	data, err := io.ReadAll(body)
	c.body = data
	return int64(len(data)), err
}

func legacyProfissionaisSemCnsECnes(t *testing.T) *sql.DB {
	t.Helper()
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	columns := []string{"CPF_PROF", "COD_CNS", "NOME_PROF", "NO_SOCIAL", "SEXO", "DATA_NASC",
		"COD_CBO", "IND_VINC", "TP_SUS_NAO_SUS", "CARGA_HORARIA_TOTAL", "CG_HORAAMB",
		"CGHORAOUTR", "CGHORAHOSP", "CNES", "NOME_FANTA", "TP_UNID_ID", "CODMUNGEST"}
	mock.ExpectQuery("SELECT prof.CPF_PROF").WithArgs("354130").WillReturnRows(
		sqlmock.NewRows(columns).AddRow("11111111111", nil, "ANA", "", "F", "1990-01-01",
			"225125", "010101", "S", 40, 20, 15, 5, nil, "UBS", "02", "354130"))
	return db
}

func legacyProfissionaisJob() worker.Job {
	return worker.Job{ID: "job-legado", TenantID: "354130", UploadURL: "ignored",
		Params: extractor.ExtractionParams{Intent: extractor.IntentCnesProfissionais,
			CodMunGest: "354130", Competencia: "202605"}}
}

func TestRunDeltaLegadoDeProfissionaisGravaNuloDasColunasAnulaveis(t *testing.T) {
	uploader := &captureUploader{}
	exe := &worker.JobExecutor{DB: legacyProfissionaisSemCnsECnes(t), Uploader: uploader,
		DeltaStore: newDeltaStore(t)}
	job := legacyProfissionaisJob()

	_, pending, ds, err := exe.RunDelta(context.Background(), &job)

	require.NoError(t, err)
	require.NoError(t, pending.Commit())
	require.Len(t, ds.Inserts, 1)
	require.Equal(t, []delta.Row{{"CPF_PROF": "11111111111", "NOME_PROF": "ANA",
		"NO_SOCIAL": "", "SEXO": "F", "DATA_NASC": "1990-01-01", "COD_CBO": "225125",
		"IND_VINC": "010101", "TP_SUS_NAO_SUS": "S", "CARGA_HORARIA_TOTAL": "40",
		"CG_HORAAMB": "20", "CGHORAOUTR": "15", "CGHORAHOSP": "5", "_op": "I"}},
		readRawOperations(t, uploader.body))
}

func TestSnapshotLegadoDeProfissionaisGravaNuloDasColunasAnulaveis(t *testing.T) {
	uploader := &captureUploader{}
	exe := &worker.JobExecutor{DB: legacyProfissionaisSemCnsECnes(t), Uploader: uploader}
	job := legacyProfissionaisJob()

	_, err := exe.Run(context.Background(), &job)

	require.NoError(t, err)
	gz, err := gzip.NewReader(bytes.NewReader(uploader.body))
	require.NoError(t, err)
	payload, err := io.ReadAll(gz)
	require.NoError(t, err)
	reader := pq.NewGenericReader[extractor.CnesProfissionalRow](bytes.NewReader(payload))
	defer reader.Close()
	rows := make([]extractor.CnesProfissionalRow, 2)
	n, err := reader.Read(rows)
	if !errors.Is(err, io.EOF) {
		require.NoError(t, err)
	}
	require.Equal(t, 1, n)
	require.Equal(t, delta.Row{"CPF_PROF": "11111111111", "COD_CNS": nil, "NOME_PROF": "ANA",
		"NO_SOCIAL": "", "SEXO": "F", "DATA_NASC": "1990-01-01", "COD_CBO": "225125",
		"IND_VINC": "010101", "TP_SUS_NAO_SUS": "S", "CARGA_HORARIA_TOTAL": int64(40),
		"CG_HORAAMB": int64(20), "CGHORAOUTR": int64(15), "CGHORAHOSP": int64(5), "CNES": nil,
		"NOME_FANTA": "UBS", "TP_UNID_ID": "02", "CODMUNGEST": "354130"}, rows[0].ToRow())
}
