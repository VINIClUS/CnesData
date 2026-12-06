package worker_test

import (
	"path/filepath"
	"testing"

	"github.com/cnesdata/dumpagent/internal/extractor"
	"github.com/cnesdata/dumpagent/internal/worker"
	"github.com/stretchr/testify/require"
)

func siaFixturesDir() string {
	return filepath.Join("..", "..", "test", "integration", "fixtures", "sia_synthetic")
}

func TestSerializacaoRawRejeitaSubtipoDesconhecido(t *testing.T) {
	_, err := worker.SerializeBPA("BPA_X", &extractor.BPAResult{})
	require.ErrorContains(t, err, "unknown_bpa_subtype=BPA_X")
	_, err = worker.SerializeSIA("SIA_X", &extractor.SIAResult{})
	require.ErrorContains(t, err, "unknown_sia_subtype=SIA_X")
}
