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
		"ESTABELECIMENTO": "UBS", "TIPO_UNIDADE": "02", "FONTE": "LOCAL"}, map[string]any(row))
}

//nolint:misspell // NOME_PROFISSIONAL is a frozen CNES field name.
func TestLinhaRawCnesLevaNuloDoFirebirdComoNuloSemTipo(t *testing.T) {
	row := CnesRawRow(extractor.CnesProfissionalRow{CPFProf: "11111111111", NomeProf: "ANA",
		CodCBO: "225125", IndVinc: "010101", TPSUSNaoSUS: "S", CodMunGest: "354130"})

	require.Equal(t, map[string]any{"CPF": "11111111111", "CNS": nil,
		"NOME_PROFISSIONAL": "ANA", "NOME_SOCIAL": "", "SEXO": nil, "CBO": "225125",
		"CNES": nil, "TIPO_VINCULO": "010101", "SUS": "S", "CH_TOTAL": int64(0),
		"CH_AMBULATORIAL": int64(0), "CH_OUTRAS": int64(0), "CH_HOSPITALAR": int64(0),
		"ESTABELECIMENTO": nil, "TIPO_UNIDADE": nil, "FONTE": "LOCAL"}, map[string]any(row))
}

func TestLinhaRawCnesPoeCodigosNaFormaCanonica(t *testing.T) {
	cases := []struct {
		name, column, value, want string
		set                       func(*extractor.CnesProfissionalRow, string)
	}{
		{"cpf_sem_zero_a_esquerda", "CPF", "1234567890", "01234567890", setCPF},
		{"cpf_com_espaco", "CPF", " 12345678901 ", "12345678901", setCPF},
		{"cpf_vazio_fica_vazio", "CPF", "  ", "", setCPF},
		{"cnes_sem_zero_a_esquerda", "CNES", "123456", "0123456", setCNES},
		{"cnes_com_espaco_no_fim", "CNES", "0123456 ", "0123456", setCNES},
		{"cnes_com_espaco_unicode", "CNES", " 123456　", "0123456", setCNES},
		{"cnes_conta_caracteres", "CNES", "é", "000000é", setCNES},
		{"cnes_longo_nao_trunca", "CNES", "12345678", "12345678", setCNES},
		{"cbo_sem_zero_a_esquerda", "CBO", "10105", "010105", setCBO},
		{"cbo_com_espaco_no_fim", "CBO", "225125 ", "225125", setCBO},
		{"vinculo_com_espaco_no_fim", "TIPO_VINCULO", "010101 ", "010101", setVinculo},
		{"vinculo_sem_zero_fica_sem_pad", "TIPO_VINCULO", "10101", "10101", setVinculo},
		{"sus_com_espaco_no_fim", "SUS", "S ", "S", setSUS},
		{"cns_com_espaco_sem_zero", "CNS", " 70000000000001 ", "70000000000001", setCNS},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			row := extractor.CnesProfissionalRow{CPFProf: "11111111111", CodCBO: "225125",
				IndVinc: "010101", TPSUSNaoSUS: "S", CNES: new("0000001")}
			tc.set(&row, tc.value)

			require.Equal(t, tc.want, CnesRawRow(row)[tc.column])
		})
	}
}

func TestLinhaRawCnesLimpaNomeETipoDoEstabelecimento(t *testing.T) {
	cases := []struct {
		name, fantasia string
		tipo           *string
		nome, unidade  any
	}{
		{"tira_espaco_das_pontas", "  UBS  CENTRO ", new(" 02 "), "UBS  CENTRO", "02"},
		{"tipo_nao_completa_zeros", "UBS", new("2"), "UBS", "2"},
		{"vazio_vira_nulo", "", new(""), nil, nil},
		{"so_espaco_vira_nulo", " \u3000", new("  "), nil, nil},
		{"tipo_nulo_fica_nulo", "UBS", nil, "UBS", nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			row := CnesRawRow(extractor.CnesProfissionalRow{NomeFanta: tc.fantasia,
				TPUnidID: tc.tipo})

			require.Equal(t, tc.nome, row["ESTABELECIMENTO"])
			require.Equal(t, tc.unidade, row["TIPO_UNIDADE"])
		})
	}
}

func setCPF(row *extractor.CnesProfissionalRow, value string)  { row.CPFProf = value }
func setCNES(row *extractor.CnesProfissionalRow, value string) { row.CNES = &value }
func setCBO(row *extractor.CnesProfissionalRow, value string)  { row.CodCBO = value }
func setCNS(row *extractor.CnesProfissionalRow, value string)  { row.CodCNS = &value }
func setSUS(row *extractor.CnesProfissionalRow, value string)  { row.TPSUSNaoSUS = value }

func setVinculo(row *extractor.CnesProfissionalRow, value string) { row.IndVinc = value }
