package worker

import (
	"maps"
	"slices"
	"testing"

	"github.com/cnesdata/dumpagent/internal/extractor"
	"github.com/stretchr/testify/require"
)

func TestLinhaRawCnesCobreExatamenteAsColunasDoPerfilRaw(t *testing.T) {
	row := CnesRawRow(extractor.CnesProfissionalRow{})

	require.ElementsMatch(t, rawProfile().FingerprintColumns, slices.Collect(maps.Keys(row)))
}

//nolint:misspell // NOME_PROFISSIONAL is a frozen CNES field name.
func TestLinhaRawCnesLevaCadaColunaFirebirdParaACanonica(t *testing.T) {
	row := CnesRawRow(extractor.CnesProfissionalRow{CPFProf: "11111111111",
		CodCNS: new("700000000000001"), NomeProf: "ANA", NoSocial: "AN", Sexo: new("F"),
		DataNasc: new("1990-01-01"), CodCBO: "225125", IndVinc: "010101", TPSUSNaoSUS: "S",
		CargaHorariaTotal: 40, CGHoraAmb: 20, CGHoraOutr: 15, CGHoraHosp: 5,
		CNES: new("0000001"), NomeFanta: "UBS", TPUnidID: new("02"), CodMunGest: "354130"})

	require.Equal(t, map[string]any{"CPF": "11111111111", "CNS": "700000000000001",
		"NOME_PROFISSIONAL": "ANA", "NOME_SOCIAL": "AN", "SEXO": "F", "CBO": "225125",
		"CNES": "0000001", "TIPO_VINCULO": "010101", "SUS": "S", "CH_TOTAL": int64(40),
		"CH_AMBULATORIAL": int64(20), "CH_OUTRAS": int64(15), "CH_HOSPITALAR": int64(5),
		"FONTE": "LOCAL"}, map[string]any(row))
}

//nolint:misspell // NOME_PROFISSIONAL is a frozen CNES field name.
func TestLinhaRawCnesLevaNuloDoFirebirdComoNuloSemTipo(t *testing.T) {
	row := CnesRawRow(extractor.CnesProfissionalRow{CPFProf: "11111111111", NomeProf: "ANA",
		CodCBO: "225125", IndVinc: "010101", TPSUSNaoSUS: "S", CodMunGest: "354130"})

	require.Equal(t, map[string]any{"CPF": "11111111111", "CNS": nil,
		"NOME_PROFISSIONAL": "ANA", "NOME_SOCIAL": "", "SEXO": nil, "CBO": "225125",
		"CNES": nil, "TIPO_VINCULO": "010101", "SUS": "S", "CH_TOTAL": int64(0),
		"CH_AMBULATORIAL": int64(0), "CH_OUTRAS": int64(0), "CH_HOSPITALAR": int64(0),
		"FONTE": "LOCAL"}, map[string]any(row))
}
