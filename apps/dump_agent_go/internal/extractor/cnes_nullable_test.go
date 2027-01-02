package extractor_test

import (
	"context"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/cnesdata/dumpagent/internal/delta"
	"github.com/cnesdata/dumpagent/internal/extractor"
	"github.com/stretchr/testify/require"
)

var profissionaisColumns = []string{"CPF_PROF", "COD_CNS", "NOME_PROF", "NO_SOCIAL", "SEXO",
	"DATA_NASC", "COD_CBO", "IND_VINC", "TP_SUS_NAO_SUS", "CARGA_HORARIA_TOTAL", "CG_HORAAMB",
	"CGHORAOUTR", "CGHORAHOSP", "CNES", "NOME_FANTA", "TP_UNID_ID", "CODMUNGEST"}

func TestExtracaoDeProfissionaisPreservaNuloNasColunasAnulaveis(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	mock.ExpectQuery("SELECT prof.CPF_PROF").WithArgs("354130").WillReturnRows(
		sqlmock.NewRows(profissionaisColumns).AddRow("11111111111", nil, "ANA", "", nil, nil,
			"225125", "010101", "S", 40, 20, 15, 5, nil, "UBS", nil, "354130"))
	conn, err := db.Conn(context.Background())
	require.NoError(t, err)
	defer conn.Close()
	out := make(chan extractor.CnesProfissionalRow, 1)

	err = extractor.ExtractCnesProfissionais(context.Background(), conn,
		extractor.ExtractionParams{CodMunGest: "354130"}, out)

	require.NoError(t, err)
	close(out)
	row := <-out
	require.Equal(t, delta.Row{"CPF_PROF": "11111111111", "COD_CNS": nil, "NOME_PROF": "ANA",
		"NO_SOCIAL": "", "SEXO": nil, "DATA_NASC": nil, "COD_CBO": "225125", "IND_VINC": "010101",
		"TP_SUS_NAO_SUS": "S", "CARGA_HORARIA_TOTAL": int64(40), "CG_HORAAMB": int64(20),
		"CGHORAOUTR": int64(15), "CGHORAHOSP": int64(5), "CNES": nil, "NOME_FANTA": "UBS",
		"TP_UNID_ID": nil, "CODMUNGEST": "354130"}, row.ToRow())
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestSelectDeProfissionaisTrocaNuloPorPadraoNasColunasNaoPonteiro(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	mock.ExpectQuery(`COALESCE\(prof\.NO_SOCIAL, ''\) AS NO_SOCIAL[\s\S]*` +
		`\(COALESCE\(vinc\.CG_HORAAMB, 0\)\s*\+\s*COALESCE\(vinc\.CGHORAOUTR, 0\)\s*\+\s*` +
		`COALESCE\(vinc\.CGHORAHOSP, 0\)\) AS CARGA_HORARIA_TOTAL[\s\S]*` +
		`COALESCE\(vinc\.CG_HORAAMB, 0\) AS CG_HORAAMB[\s\S]*` +
		`COALESCE\(vinc\.CGHORAOUTR, 0\) AS CGHORAOUTR[\s\S]*` +
		`COALESCE\(vinc\.CGHORAHOSP, 0\) AS CGHORAHOSP`).
		WithArgs("354130").WillReturnRows(sqlmock.NewRows(profissionaisColumns))
	conn, err := db.Conn(context.Background())
	require.NoError(t, err)
	defer conn.Close()

	err = extractor.ExtractCnesProfissionais(context.Background(), conn,
		extractor.ExtractionParams{CodMunGest: "354130"}, make(chan extractor.CnesProfissionalRow))

	require.NoError(t, err)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestSelectDeProfissionaisTrazEstabelecimentoNaOrdemDoScan(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	mock.ExpectQuery(`est\.CNES,\s*est\.NOME_FANTA,\s*est\.TP_UNID_ID,\s*est\.CODMUNGEST\s+FROM`).
		WithArgs("354130").WillReturnRows(sqlmock.NewRows(profissionaisColumns).
		AddRow("11111111111", nil, "ANA", "", nil, nil, "225125", "010101", "S", 40, 20, 15, 5,
			"0000001", "UBS", "02", "354130"))
	conn, err := db.Conn(context.Background())
	require.NoError(t, err)
	defer conn.Close()
	out := make(chan extractor.CnesProfissionalRow, 1)

	err = extractor.ExtractCnesProfissionais(context.Background(), conn,
		extractor.ExtractionParams{CodMunGest: "354130"}, out)

	require.NoError(t, err)
	row := (<-out).ToRow()
	require.Equal(t, []any{"0000001", "UBS", "02", "354130"},
		[]any{row["CNES"], row["NOME_FANTA"], row["TP_UNID_ID"], row["CODMUNGEST"]})
}
