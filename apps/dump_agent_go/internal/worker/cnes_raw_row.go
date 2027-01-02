package worker

import (
	"strings"
	"unicode/utf8"

	"github.com/cnesdata/dumpagent/internal/delta"
	"github.com/cnesdata/dumpagent/internal/extractor"
)

// cnesRawNames espelha MAP_PROFISSIONAL_RAW (data_processor, cnes_local_adapter.py) no schema
// raw v2: chave Firebird de CnesProfissionalRow.ToRow -> coluna canônica de rawProfile.
// DATA_NASC não faz parte do raw v2.
//
//nolint:misspell // NOME_PROFISSIONAL is a frozen CNES field name.
var cnesRawNames = map[string]string{
	"CPF_PROF": "CPF", "COD_CNS": "CNS", "NOME_PROF": "NOME_PROFISSIONAL",
	"NO_SOCIAL": "NOME_SOCIAL", "SEXO": "SEXO", "COD_CBO": "CBO", "CNES": "CNES",
	"IND_VINC": "TIPO_VINCULO", "TP_SUS_NAO_SUS": "SUS", "CARGA_HORARIA_TOTAL": "CH_TOTAL",
	"CG_HORAAMB": "CH_AMBULATORIAL", "CGHORAOUTR": "CH_OUTRAS", "CGHORAHOSP": "CH_HOSPITALAR",
	"NOME_FANTA": "ESTABELECIMENTO", "TP_UNID_ID": "TIPO_UNIDADE",
}

// Canonical form of the delta identity codes (data dictionary RQ-012): trim, then left-pad a
// non-empty value with zeros up to the width (0 = trim only). normalize_cnes_local applies the
// same _CANONICAL_WIDTHS when it reads the raw, so both sides build the same identity.
var cnesCanonicalWidths = map[string]int{
	"CPF": 11, "CNS": 0, "CNES": 7, "CBO": 6, "TIPO_VINCULO": 0, "SUS": 0,
}

// CnesRawRow converte a linha Firebird do extrator CNES no schema raw CNES_VINCULO.
//
// Returns: linha com exatamente as colunas de rawProfile, códigos na forma canônica; FONTE LOCAL.
func CnesRawRow(row extractor.CnesProfissionalRow) delta.Row {
	source := row.ToRow()
	raw := make(delta.Row, len(cnesRawNames)+1)
	for firebird, canonical := range cnesRawNames {
		raw[canonical] = source[firebird]
	}
	for column, width := range cnesCanonicalWidths {
		raw[column] = canonicalCode(raw[column], width)
	}
	for _, column := range []string{"ESTABELECIMENTO", "TIPO_UNIDADE"} {
		raw[column] = blankToNull(raw[column])
	}
	raw["FONTE"] = "LOCAL"
	return raw
}

func blankToNull(value any) any {
	if text := canonicalCode(value, 0); text != "" {
		return text
	}
	return nil
}

func canonicalCode(value any, width int) any {
	text, ok := value.(string)
	if !ok {
		return value
	}
	text = strings.TrimSpace(text)
	if missing := width - utf8.RuneCountInString(text); text != "" && missing > 0 {
		return strings.Repeat("0", missing) + text
	}
	return text
}
