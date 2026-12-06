// Package worker orquestra job execution.
package worker

import (
	"github.com/cnesdata/dumpagent/internal/extractor"
)

func canonicalIntent(intent string) string {
	switch intent {
	case "cnes_profissionais":
		return extractor.IntentCnesProfissionais
	case "cnes_estabelecimentos":
		return extractor.IntentCnesEstabelecimentos
	case "cnes_equipes":
		return extractor.IntentCnesEquipes
	default:
		return intent
	}
}
