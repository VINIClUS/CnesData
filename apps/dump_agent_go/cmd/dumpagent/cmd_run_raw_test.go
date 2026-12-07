package main

import (
	"testing"
	"time"

	"github.com/cnesdata/dumpagent/internal/rawclient"
	"github.com/stretchr/testify/require"
)

func TestClaimRawMontaJobComIdentidadeDoServidor(t *testing.T) {
	client := rawclient.New("https://api.example", nil, "", "")
	claim := rawclient.Claim{
		JobID: "job-1", AgentID: "registered-agent", SourceType: "SIHD",
		FileSubtype: "SIHD_INTERNACAO", Competencia: "2026-09",
		SnapshotMode: "FULL", FencingToken: 2,
		RawUploadPath: "/api/v1/edge/jobs/job-1/raw-object",
	}

	job, err := rawJobFromClaim(client, "354130", claim)

	require.NoError(t, err)
	require.Equal(t, "registered-agent", job.RawRequest.AgentID)
	require.Equal(t, "202609", job.Params.Competencia)
	require.Equal(t, "https://api.example/api/v1/edge/jobs/job-1/raw-object", job.UploadURL)
	require.Equal(t, job.RawRequest.CreatedAt.Truncate(time.Microsecond),
		job.RawRequest.CreatedAt)
}

func TestClaimRawUsaTenantComoMunicipioQuandoCodMunAusente(t *testing.T) {
	t.Setenv("COD_MUN_IBGE", "")
	client := rawclient.New("https://api.example", nil, "", "")
	claim := rawclient.Claim{
		JobID: "job-1", AgentID: "agent", SourceType: "CNES_LOCAL",
		FileSubtype: "CNES_VINCULO", Competencia: "2026-09", SnapshotMode: "FULL",
		FencingToken: 2, RawUploadPath: "/api/v1/edge/jobs/job-1/raw-object",
	}

	job, err := rawJobFromClaim(client, "354130", claim)
	require.NoError(t, err)
	require.Equal(t, "354130", job.Params.CodMunGest)

	t.Setenv("COD_MUN_IBGE", "354100")
	job, err = rawJobFromClaim(client, "tenant-x", claim)
	require.NoError(t, err)
	require.Equal(t, "354100", job.Params.CodMunGest)
}

func TestClaimRawPropagaLeaseUntilParaOJob(t *testing.T) {
	until := time.Date(2026, 12, 6, 12, 5, 0, 0, time.UTC)
	client := rawclient.New("https://api.example", nil, "", "")
	claim := rawclient.Claim{
		JobID: "job-1", AgentID: "agent", SourceType: "CNES_LOCAL",
		FileSubtype: "CNES_VINCULO", Competencia: "2026-09", SnapshotMode: "FULL",
		FencingToken: 2, LeaseUntil: until,
		RawUploadPath: "/api/v1/edge/jobs/job-1/raw-object",
	}

	job, err := rawJobFromClaim(client, "354130", claim)
	require.NoError(t, err)
	require.True(t, until.Equal(job.LeaseUntil))
}
