package worker_test

import (
	"fmt"
	"testing"

	"github.com/cnesdata/dumpagent/internal/delta"
	"github.com/cnesdata/dumpagent/internal/extractor"
	"github.com/cnesdata/dumpagent/internal/manifest"
	"github.com/cnesdata/dumpagent/internal/worker"
	"github.com/stretchr/testify/require"
)

type formatChange struct {
	name   string
	s0, s1 extractor.CnesProfissionalRow
}

type formatEdit func(*extractor.CnesProfissionalRow)

func formatted(seq string, total int64, edit formatEdit) extractor.CnesProfissionalRow {
	row := goldenProfessional(seq, "010101", total)
	if edit != nil {
		edit(&row)
	}
	return row
}

func identityFormatEdits() []struct {
	name   string
	s0, s1 formatEdit
} {
	return []struct {
		name   string
		s0, s1 formatEdit
	}{
		{"cnes_sem_zero_a_esquerda", func(r *extractor.CnesProfissionalRow) { r.CNES = new("123456") },
			func(r *extractor.CnesProfissionalRow) { r.CNES = new("0123456") }},
		{"cnes_com_espaco_no_fim", func(r *extractor.CnesProfissionalRow) { r.CNES = new("0000001 ") },
			nil},
		{"cpf_sem_zero_a_esquerda", func(r *extractor.CnesProfissionalRow) { r.CPFProf = r.CPFProf[1:] },
			func(r *extractor.CnesProfissionalRow) { r.CPFProf = "0" + r.CPFProf[1:] }},
		{"cpf_com_espaco_no_fim", func(r *extractor.CnesProfissionalRow) { r.CPFProf += " " }, nil},
		{"cbo_sem_zero_a_esquerda", func(r *extractor.CnesProfissionalRow) { r.CodCBO = "10105" },
			func(r *extractor.CnesProfissionalRow) { r.CodCBO = "010105" }},
		{"cbo_com_espaco_no_fim", func(r *extractor.CnesProfissionalRow) { r.CodCBO += " " }, nil},
		{"vinculo_com_espaco_no_fim", func(r *extractor.CnesProfissionalRow) { r.IndVinc += " " }, nil},
		{"sus_com_espaco_no_fim", func(r *extractor.CnesProfissionalRow) { r.TPSUSNaoSUS = "S " }, nil},
		{"cns_com_espaco_no_fim", func(r *extractor.CnesProfissionalRow) {
			r.CodCNS = new(*r.CodCNS + " ")
		}, nil},
	}
}

func identityFormatChanges() []formatChange {
	edits := identityFormatEdits()
	changes := make([]formatChange, len(edits))
	for i, edit := range edits {
		seq := fmt.Sprintf("%03d", i+1)
		changes[i] = formatChange{edit.name, formatted(seq, 40, edit.s0), formatted(seq, 40, edit.s1)}
	}
	return changes
}

func identityFormatScenario() deltaScenario {
	scenario := deltaScenario{name: "formatacao_da_identidade"}
	for _, change := range identityFormatChanges() {
		scenario.s0, scenario.s1 = append(scenario.s0, change.s0), append(scenario.s1, change.s1)
	}
	edit := identityFormatEdits()[0]
	scenario.s0 = append(scenario.s0, formatted("099", 40, edit.s0))
	scenario.s1 = append(scenario.s1, formatted("099", 20, edit.s1))
	return scenario
}

func withCNES(row extractor.CnesProfissionalRow, cnes *string) extractor.CnesProfissionalRow {
	row.CNES = cnes
	return row
}

func nullBlankChanges() []formatChange {
	row := func(seq string) extractor.CnesProfissionalRow {
		return goldenProfessional(seq, "010101", 40)
	}
	return []formatChange{
		{"cnes_nulo_para_vazio", withCNES(row("101"), nil), withCNES(row("101"), new(""))},
		{"cnes_nulo_para_espaco", withCNES(row("102"), nil), withCNES(row("102"), new("  "))},
		{"cnes_vazio_para_nulo", withCNES(row("103"), new("")), withCNES(row("103"), nil)},
	}
}

func nullBlankScenario() deltaScenario {
	scenario := deltaScenario{name: "nulo_e_vazio_na_identidade"}
	for _, change := range nullBlankChanges() {
		scenario.s0, scenario.s1 = append(scenario.s0, change.s0), append(scenario.s1, change.s1)
	}
	return scenario
}

func deltaOperations(t *testing.T, change formatChange) []delta.Row {
	t.Helper()
	executor, job := newRawExecutor(t), rawJob()
	captureRawPayload(t, executor, &job, []extractor.CnesProfissionalRow{change.s0})
	confirmRawExecutor(t, executor, job)
	job.ID, job.FencingToken = "delta-job", 8
	job.RawRequest.SnapshotMode = manifest.SnapshotModeDelta
	payload := captureRawPayload(t, executor, &job, []extractor.CnesProfissionalRow{change.s1})
	return readRawOperations(t, payload)
}

func TestDeltaCnesComSoFormatacaoDiferenteNaoEmiteOperacao(t *testing.T) {
	for _, change := range identityFormatChanges() {
		t.Run(change.name, func(t *testing.T) {
			require.Empty(t, deltaOperations(t, change))
		})
	}
}

func TestDeltaCnesComCnesNuloOuVazioMantemAIdentidadeEEmiteSoUpdate(t *testing.T) {
	for _, change := range nullBlankChanges() {
		t.Run(change.name, func(t *testing.T) {
			operations := deltaOperations(t, change)

			require.Len(t, operations, 1)
			require.Equal(t, "U", operations[0]["_op"])
			require.Equal(t, worker.CnesRawRow(change.s1)["CNES"], operations[0]["CNES"])
		})
	}
}
