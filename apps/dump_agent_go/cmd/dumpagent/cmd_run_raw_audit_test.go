package main

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/cnesdata/dumpagent/internal/breaker"
	"github.com/stretchr/testify/require"
)

const auditClaimBody = `{"job_id":"job-audit","agent_id":"agent","source_type":"CNES_LOCAL",` +
	`"file_subtype":"CNES_VINCULO","competencia":"2026-01","requested_snapshot_mode":"FULL",` +
	`"fencing_token":3,"attempt":1,"lease_until":"2099-01-01T00:00:00Z",` +
	`"raw_upload_path":"/api/v1/edge/jobs/job-audit/raw-object"}`

type auditAPI struct {
	mu       sync.Mutex
	claimed  bool
	expiring bool
	down     bool
	putDown  bool
	refusals int
	hits     map[string]int
}

func (a *auditAPI) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	a.mu.Lock()
	defer a.mu.Unlock()
	_, _ = io.Copy(io.Discard, r.Body)
	kind := r.URL.Path[strings.LastIndex(r.URL.Path, "/")+1:]
	a.hits[kind]++
	switch {
	case kind == "heartbeat":
		_, _ = w.Write([]byte(`{"lease_until":"2099-01-01T00:00:00Z"}`))
	case a.down:
		panic(http.ErrAbortHandler)
	case kind == "raw-object" && a.putDown:
		w.WriteHeader(http.StatusInternalServerError)
	case kind == "next" && !a.claimed:
		a.claimed = true
		body := auditClaimBody
		if a.expiring {
			body = strings.Replace(body, "2099-01-01", "2000-01-01", 1)
		}
		_, _ = w.Write([]byte(body))
	case kind == "next":
		w.WriteHeader(http.StatusNoContent)
	case kind == "raw-manifests" && a.refusals > 0:
		a.refusals--
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte(`{}`))
	case kind == "raw-manifests":
		_, _ = w.Write([]byte(`{"manifest_sha256":"` + strings.Repeat("b", 64) + `"}`))
	}
}

func (a *auditAPI) total() int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.hits["raw-object"] + a.hits["raw-manifests"]
}

func (a *auditAPI) heartbeats() int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.hits["heartbeat"]
}

func newAuditRun(t *testing.T, api *auditAPI) (runBootConfig, rawDatabases) {
	t.Helper()
	api.hits = map[string]int{}
	server := httptest.NewServer(api)
	t.Cleanup(server.Close)
	appData := t.TempDir()
	t.Setenv("AGENT_APPDATA_DIR", appData)
	t.Setenv("CENTRAL_API_URL", server.URL)
	t.Setenv("TENANT_ID", "354130")
	t.Setenv("COD_MUN_IBGE", "")
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	expectCnesFirebird(mock, 30)
	return runBootConfig{appData: appData, machineID: "machine"}, rawDatabases{cnes: db}
}

func claimAndProcess(t *testing.T, run rawRun) {
	t.Helper()
	jobs := run.claimBatch(context.Background())
	require.Len(t, jobs, 1)
	run.processBatch(jobs)
	jobs[0].Stop()
}

func auditLines(t *testing.T, appData string) (string, []map[string]any) {
	t.Helper()
	files, err := filepath.Glob(filepath.Join(appData, "audit", "events-*.jsonl"))
	require.NoError(t, err)
	require.Len(t, files, 1)
	content, err := os.ReadFile(files[0])
	require.NoError(t, err)
	var events []map[string]any
	for _, line := range strings.Split(strings.TrimSpace(string(content)), "\n") {
		var event map[string]any
		require.NoError(t, json.Unmarshal([]byte(line), &event))
		events = append(events, event)
	}
	return files[0], events
}

func lifecycles(events []map[string]any) []string {
	var out []string
	for _, event := range events {
		out = append(out, event["lifecycle"].(string))
	}
	return out
}

func TestRawComDrainAposReinicioGravaTrilhaVerificavelPeloAuditVerify(t *testing.T) {
	boot, db := newAuditRun(t, &auditAPI{refusals: 1})
	run, closeRun, err := prepareRawRun(boot, db)
	require.NoError(t, err)
	claimAndProcess(t, run)
	require.Error(t, run.drain(context.Background()))
	closeRun()
	run, closeRun, err = prepareRawRun(boot, db)
	require.NoError(t, err)
	defer closeRun()
	require.NoError(t, run.drain(context.Background()))

	path, events := auditLines(t, boot.appData)
	require.Equal(t, []string{"extracted", "uploaded", "committed"}, lifecycles(events))
	for _, event := range events {
		require.Equal(t, "cnes", event["source"])
		require.Equal(t, "202601", event["competencia"])
		require.Equal(t, "job-audit", event["job_id"])
		require.Equal(t, "354130", event["tenant_id"])
		require.Equal(t, "machine", event["machine_id"])
		require.Len(t, event["sha256"], 64)
		require.Positive(t, event["size_bytes"])
	}
	content, err := os.ReadFile(path)
	require.NoError(t, err)
	require.NotContains(t, string(content), "11111111111")
	require.NotContains(t, string(content), "700000000000001")
	require.NotContains(t, string(content), "BRUNO")
	require.Equal(t, 0, cmdAudit([]string{"verify", path}))
	tampered := strings.Replace(string(content), "committed", "aborted", 1)
	require.NoError(t, os.WriteFile(path, []byte(tampered), 0o600))
	require.Equal(t, 1, cmdAudit([]string{"verify", path}))
}

func TestApiForaAbreOCircuitoSemAbortarNemCalarOHeartbeat(t *testing.T) {
	api := &auditAPI{}
	boot, db := newAuditRun(t, api)
	run, closeRun, err := prepareRawRun(boot, db)
	require.NoError(t, err)
	defer closeRun()
	jobs := run.claimBatch(context.Background())
	require.Len(t, jobs, 1)
	defer jobs[0].Stop()
	api.mu.Lock()
	api.down = true
	api.mu.Unlock()
	run.processBatch(jobs)
	for range 10 {
		require.Error(t, run.drain(context.Background()))
	}

	require.Equal(t, 5, api.total())
	require.ErrorIs(t, run.drain(context.Background()), breaker.ErrOpen)
	_, err = run.leases.Heartbeat(context.Background(), "job-audit", 3)
	require.NoError(t, err)
	items, err := run.outbox.Peek(10)
	require.NoError(t, err)
	require.Len(t, items, 1)
	_, events := auditLines(t, boot.appData)
	require.Equal(t, []string{"extracted"}, lifecycles(events))
}

func TestManifestoRecusandoAbreOCircuitoMesmoComUploadAceito(t *testing.T) {
	api := &auditAPI{refusals: 100}
	boot, db := newAuditRun(t, api)
	run, closeRun, err := prepareRawRun(boot, db)
	require.NoError(t, err)
	defer closeRun()
	claimAndProcess(t, run)
	for range 5 {
		require.Error(t, run.drain(context.Background()))
	}
	sent := api.total()

	require.ErrorIs(t, run.drain(context.Background()), breaker.ErrOpen)
	require.Equal(t, sent, api.total())
}

func TestFalhaDeArmazenamentoNoUploadNaoAbreOCircuito(t *testing.T) {
	boot, db := newAuditRun(t, &auditAPI{putDown: true})
	run, closeRun, err := prepareRawRun(boot, db)
	require.NoError(t, err)
	defer closeRun()
	claimAndProcess(t, run)

	for range 8 {
		err := run.drain(context.Background())
		require.Error(t, err)
		require.NotErrorIs(t, err, breaker.ErrOpen)
	}
}

func TestRenovacaoDaLeaseSegueComOCircuitoAberto(t *testing.T) {
	api := &auditAPI{refusals: 100, expiring: true}
	boot, db := newAuditRun(t, api)
	run, closeRun, err := prepareRawRun(boot, db)
	require.NoError(t, err)
	defer closeRun()
	jobs := run.claimBatch(context.Background())
	require.Len(t, jobs, 1)
	defer jobs[0].Stop()
	run.processBatch(jobs)
	for range 5 {
		require.Error(t, run.drain(context.Background()))
	}
	require.ErrorIs(t, run.drain(context.Background()), breaker.ErrOpen)
	before := api.heartbeats()

	require.Eventually(t, func() bool { return api.heartbeats() > before },
		rawLeaseFloor+3*time.Second, 50*time.Millisecond)
}
