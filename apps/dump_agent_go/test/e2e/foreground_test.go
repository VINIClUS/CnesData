//go:build e2e

package e2e_test

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cnesdata/dumpagent/internal/delta"
	"github.com/cnesdata/dumpagent/internal/extractor"
	"github.com/cnesdata/dumpagent/internal/manifest"
	"github.com/cnesdata/dumpagent/internal/queue"
	"github.com/cnesdata/dumpagent/internal/rawclient"
	"github.com/cnesdata/dumpagent/internal/secrets"
	"github.com/cnesdata/dumpagent/internal/upload"
	"github.com/cnesdata/dumpagent/internal/worker"
	"github.com/stretchr/testify/require"
)

const testJobID = "11111111-1111-1111-1111-111111111111"

type edgeCounters struct {
	claims, uploads, manifests int32
	uploadedBytes              int64
}

func edgeServer(t *testing.T, counters *edgeCounters) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/api/v1/edge/jobs/next":
			if atomic.AddInt32(&counters.claims, 1) > 1 {
				w.WriteHeader(http.StatusNoContent)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"job_id": testJobID, "agent_id": "agent", "source_type": "CNES_LOCAL",
				"file_subtype": "CNES_VINCULO", "competencia": "2026-01",
				"requested_snapshot_mode": "FULL", "fencing_token": 3, "attempt": 1,
				"raw_upload_path": "/api/v1/edge/jobs/" + testJobID + "/raw-object",
			})
		case strings.HasSuffix(r.URL.Path, "/raw-object"):
			atomic.AddInt32(&counters.uploads, 1)
			n, _ := io.Copy(io.Discard, r.Body)
			atomic.StoreInt64(&counters.uploadedBytes, n)
			w.WriteHeader(http.StatusOK)
		case r.URL.Path == "/api/v1/edge/raw-manifests":
			atomic.AddInt32(&counters.manifests, 1)
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"manifest_sha256": strings.Repeat("b", 64), "full_resync_required": false,
			})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(srv.Close)
	return srv
}

func jobFromClaim(t *testing.T, client *rawclient.Client, claim *rawclient.Claim) *worker.Job {
	t.Helper()
	url, err := client.UploadURL(claim.RawUploadPath)
	require.NoError(t, err)
	return &worker.Job{
		ID: claim.JobID, TenantID: "354130", UploadURL: url,
		FencingToken: claim.FencingToken, Attempt: claim.Attempt,
		Params: extractor.ExtractionParams{
			Intent: extractor.IntentCnesProfissionais, Competencia: "202601",
		},
		RawRequest: &manifest.BuildRequest{
			SourceType: manifest.SourceTypeCNESLocal, FileSubtype: claim.FileSubtype,
			Competencia: claim.Competencia, AgentID: claim.AgentID, AgentVersion: "e2e",
			SchemaVersion: "2", SnapshotMode: manifest.SnapshotMode(claim.SnapshotMode),
			CreatedAt: time.Now().UTC().Truncate(time.Microsecond),
		},
	}
}

//nolint:misspell // NOME_PROFISSIONAL is a frozen CNES field name.
func cnesRow() delta.Row {
	return delta.Row{"CPF": "synthetic", "CNES": "unit", "CBO": "role", "CNS": "card",
		"NOME_PROFISSIONAL": "Teste", "NOME_SOCIAL": nil, "SEXO": "F", "TIPO_VINCULO": "1",
		"SUS": "S", "CH_TOTAL": int64(40), "CH_AMBULATORIAL": int64(20),
		"CH_OUTRAS": int64(0), "CH_HOSPITALAR": int64(20),
		"ESTABELECIMENTO": "UBS", "TIPO_UNIDADE": "02", "FONTE": "CNES_LOCAL"}
}

func TestForeground_SmokeRawEndToEnd(t *testing.T) {
	counters := &edgeCounters{}
	srv := edgeServer(t, counters)
	dir := t.TempDir()
	out, err := queue.Open(filepath.Join(dir, "outbox.db"))
	require.NoError(t, err)
	t.Cleanup(func() { _ = out.Close() })
	store, err := delta.Open(filepath.Join(dir, "delta.db"), secrets.NewStore(dir))
	require.NoError(t, err)
	t.Cleanup(func() { _ = store.Close() })
	client := rawclient.New(srv.URL, srv.Client())
	spool := filepath.Join(dir, "spool")
	exe := &worker.JobExecutor{DeltaStore: store, RawOutbox: out, RawSpoolDirectory: spool,
		RawUploader: upload.NewHTTP(client.HTTPClient()),
		RawExtract: func(context.Context, worker.Job) ([]delta.Row, error) {
			return []delta.Row{cnesRow()}, nil
		}}
	drainer := worker.NewRawDrainer(client, store)
	drainer.SpoolDirectory, drainer.Uploader = spool, exe.RawUploader

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	claim, err := client.Next(ctx)
	require.NoError(t, err)
	require.NotNil(t, claim)
	_, err = exe.RunRawSource(ctx, []*worker.Job{jobFromClaim(t, client, claim)})
	require.NoError(t, err)
	require.NoError(t, drainer.Drain(ctx, out))
	next, err := client.Next(ctx)
	require.NoError(t, err)
	require.Nil(t, next)

	require.GreaterOrEqual(t, atomic.LoadInt32(&counters.uploads), int32(1))
	require.Equal(t, int32(1), atomic.LoadInt32(&counters.manifests))
	require.Greater(t, atomic.LoadInt64(&counters.uploadedBytes), int64(0))
	items, err := out.Peek(10)
	require.NoError(t, err)
	require.Empty(t, items)
}
