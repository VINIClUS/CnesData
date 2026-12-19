package worker

import (
	"github.com/cnesdata/dumpagent/internal/delta"
	"github.com/cnesdata/dumpagent/internal/extractor"
)

// cnesRawNames espelha MAP_PROFISSIONAL_RAW (data_processor, cnes_local_adapter.py) no schema
// raw v1: chave Firebird de CnesProfissionalRow.ToRow -> coluna canônica de rawProfile.
// DATA_NASC e as colunas do estabelecimento não fazem parte do raw v1.
//
//nolint:misspell // NOME_PROFISSIONAL is a frozen CNES field name.
var cnesRawNames = map[string]string{
	"CPF_PROF": "CPF", "COD_CNS": "CNS", "NOME_PROF": "NOME_PROFISSIONAL",
	"NO_SOCIAL": "NOME_SOCIAL", "SEXO": "SEXO", "COD_CBO": "CBO", "CNES": "CNES",
	"IND_VINC": "TIPO_VINCULO", "TP_SUS_NAO_SUS": "SUS", "CARGA_HORARIA_TOTAL": "CH_TOTAL",
	"CG_HORAAMB": "CH_AMBULATORIAL", "CGHORAOUTR": "CH_OUTRAS", "CGHORAHOSP": "CH_HOSPITALAR",
}

// CnesRawRow converte a linha Firebird do extrator CNES no schema raw CNES_VINCULO.
//
// Returns: linha com exatamente as colunas de rawProfile; FONTE fixa em LOCAL.
func CnesRawRow(row extractor.CnesProfissionalRow) delta.Row {
	source := row.ToRow()
	raw := make(delta.Row, len(cnesRawNames)+1)
	for firebird, canonical := range cnesRawNames {
		raw[canonical] = source[firebird]
	}
	raw["FONTE"] = "LOCAL"
	return raw
}
