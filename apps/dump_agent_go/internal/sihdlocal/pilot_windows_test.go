//go:build windows

package sihdlocal_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/cnesdata/dumpagent/internal/extractor"
	"github.com/cnesdata/dumpagent/internal/platform"
	"github.com/cnesdata/dumpagent/internal/sihdlocal"
	"github.com/stretchr/testify/require"
)

func TestPilotoExtraiMaiorCompetenciaComumSemExporAIH(t *testing.T) {
	if os.Getenv("SIHD_E2E") != "1" {
		t.Skip("sihd_e2e=disabled")
	}
	appData, err := platform.AppDataDir()
	require.NoError(t, err)
	config, err := sihdlocal.ConfigFromEnv(os.Getenv,
		filepath.Join(appData, "secrets"), os.Getenv("SIHD_HELPER_PATH"))
	require.NoError(t, err)
	client := sihdlocal.NewClient(config)
	current := time.Now()
	for offset := 0; offset < 36; offset++ {
		month := time.Date(current.Year(), current.Month(), 1, 0, 0, 0, 0,
			time.Local).AddDate(0, -offset, 0).Format("200601")
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()
		internacoes, err := extractor.ExtractSihdRaw(
			ctx, client, month, "SIHD_INTERNACAO")
		require.NoError(t, err, fmt.Sprintf("competencia=%s subtype=internacao", month))
		procedimentos, err := extractor.ExtractSihdRaw(
			ctx, client, month, "SIHD_PROC_AIH")
		require.NoError(t, err, fmt.Sprintf("competencia=%s subtype=procedimento", month))
		if len(internacoes) == 0 || len(procedimentos) == 0 {
			continue
		}
		var total float64
		for _, row := range procedimentos {
			if value, ok := row["PA_VALOR"].(string); ok {
				amount, parseErr := strconv.ParseFloat(value, 64)
				require.NoError(t, parseErr)
				total += amount
			}
		}
		t.Logf("competencia=%s internacoes=%d procedimentos=%d total_procedimentos=%.2f",
			month, len(internacoes), len(procedimentos), total)
		return
	}
	t.Fatal("sihd_competencia_comum=not_found")
}
