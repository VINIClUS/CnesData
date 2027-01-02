package worker_test

import (
	"testing"

	"github.com/cnesdata/dumpagent/internal/extractor"
	"github.com/cnesdata/dumpagent/internal/worker"
	"github.com/stretchr/testify/require"
)

func withEstablishment(seq, nome string, tipo *string) extractor.CnesProfissionalRow {
	row := goldenProfessional(seq, "010101", 40)
	row.NomeFanta, row.TPUnidID = nome, tipo
	return row
}

func establishmentChanges() []formatChange {
	row := withEstablishment
	return []formatChange{
		{"troca_de_nome", row("201", "UBS ANTIGA", new("02")), row("201", "UBS NOVA", new("02"))},
		{"troca_de_tipo", row("202", "UBS", new("01")), row("202", "UBS", new("02"))},
		{"nome_apagado", row("203", "UBS", new("02")), row("203", "  ", new("02"))},
		{"tipo_informado", row("204", "UBS", nil), row("204", "UBS", new("02"))},
	}
}

func establishmentFormatChanges() []formatChange {
	row := withEstablishment
	return []formatChange{
		{"nome_com_espaco_no_fim", row("205", "UBS ", new("02")), row("205", "UBS", new("02"))},
		{"tipo_com_espaco_no_fim", row("206", "UBS", new("2 ")), row("206", "UBS", new("2"))},
		{"tipo_nulo_para_vazio", row("207", "UBS", nil), row("207", "UBS", new(""))},
	}
}

func establishmentScenario() deltaScenario {
	scenario := deltaScenario{name: "troca_do_estabelecimento"}
	for _, change := range append(establishmentChanges(), establishmentFormatChanges()...) {
		scenario.s0, scenario.s1 = append(scenario.s0, change.s0), append(scenario.s1, change.s1)
	}
	removed := withEstablishment("208", "UBS", new("02"))
	scenario.s0 = append(scenario.s0, removed)
	return scenario
}

func TestDeltaCnesEmiteUpdateQuandoNomeOuTipoDoEstabelecimentoMuda(t *testing.T) {
	for _, change := range establishmentChanges() {
		t.Run(change.name, func(t *testing.T) {
			operations := deltaOperations(t, change)

			require.Len(t, operations, 1)
			require.Equal(t, "U", operations[0]["_op"])
			want := worker.CnesRawRow(change.s1)
			require.Equal(t, want["ESTABELECIMENTO"], operations[0]["ESTABELECIMENTO"])
			require.Equal(t, want["TIPO_UNIDADE"], operations[0]["TIPO_UNIDADE"])
		})
	}
}

func TestDeltaCnesIgnoraSoFormatacaoDoEstabelecimento(t *testing.T) {
	for _, change := range establishmentFormatChanges() {
		t.Run(change.name, func(t *testing.T) {
			require.Empty(t, deltaOperations(t, change))
		})
	}
}
