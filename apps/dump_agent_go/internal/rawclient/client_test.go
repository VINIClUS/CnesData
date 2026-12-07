package rawclient

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/cnesdata/dumpagent/internal/queue"
	"github.com/stretchr/testify/require"
)

func TestClaimUsaTokenLocalERetornaAgenteDoServidor(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		require.Equal(t, "raw-secret", r.Header.Get("X-Raw-Token"))
		require.Equal(t, "machine-1", r.Header.Get("X-Raw-Agent-Id"))
		_, _ = w.Write([]byte(`{"job_id":"job-1","agent_id":"registered-agent",` +
			`"source_type":"SIHD","file_subtype":"SIHD_INTERNACAO",` +
			`"competencia":"2026-09","requested_snapshot_mode":"FULL",` +
			`"fencing_token":2,"lease_until":"2026-09-26T21:00:00Z",` +
			`"raw_upload_path":"/api/v1/edge/jobs/job-1/raw-object"}`))
	}))
	defer srv.Close()
	client := New(srv.URL, srv.Client(), "raw-secret", "machine-1")

	claim, err := client.Next(context.Background())

	require.NoError(t, err)
	require.Equal(t, "registered-agent", claim.AgentID)
	require.Equal(t, uint64(2), claim.FencingToken)
}

func TestClaimDistingueFilaVaziaErroHTTPERespostaInvalida(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status int
		body   string
		want   string
	}{
		{"empty", http.StatusNoContent, "", ""},
		{"error", http.StatusServiceUnavailable, "", "raw_claim_status=503"},
		{"invalid", http.StatusOK, "{", "unexpected EOF"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(tc.status)
				_, _ = w.Write([]byte(tc.body))
			}))
			defer srv.Close()
			claim, err := New(srv.URL, srv.Client(), "", "").Next(context.Background())
			require.Nil(t, claim)
			if tc.want == "" {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, tc.want)
			}
		})
	}
}

func TestHeartbeatEnviaFenceERetornaNovaLease(t *testing.T) {
	until := time.Date(2026, 12, 6, 12, 5, 0, 0, time.UTC)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		require.Equal(t, "/api/v1/edge/jobs/job-1/heartbeat", r.URL.Path)
		require.Equal(t, http.MethodPost, r.Method)
		var body map[string]uint64
		require.NoError(t, json.NewDecoder(r.Body).Decode(&body))
		require.Equal(t, uint64(7), body["fencing_token"])
		_ = json.NewEncoder(w).Encode(map[string]any{
			"job_id": "job-1", "fencing_token": 7, "lease_until": until})
	}))
	defer srv.Close()
	client := New(srv.URL, srv.Client(), "", "")

	got, err := client.Heartbeat(context.Background(), "job-1", 7)
	require.NoError(t, err)
	require.True(t, until.Equal(got))
}

func TestHeartbeatClassificaPerdaDeLease(t *testing.T) {
	cases := []struct {
		status int
		detail string
		lost   bool
	}{
		{http.StatusConflict, "job_fence_rejected", true},
		{http.StatusConflict, "job_owner_lost", true},
		{http.StatusConflict, "job_lease_expired", true},
		{http.StatusConflict, "job_not_leased", true},
		{http.StatusNotFound, "job_missing", true},
		{http.StatusConflict, "conflict", false},
		{http.StatusServiceUnavailable, "", false},
		{http.StatusForbidden, "job_identity_mismatch", false},
	}
	for _, tc := range cases {
		t.Run(fmt.Sprintf("%d_%s", tc.status, tc.detail), func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(tc.status)
				_ = json.NewEncoder(w).Encode(map[string]string{"detail": tc.detail})
			}))
			defer srv.Close()
			_, err := New(srv.URL, srv.Client(), "", "").Heartbeat(context.Background(), "job-1", 7)
			require.ErrorContains(t, err, fmt.Sprintf("raw_heartbeat_status=%d", tc.status))
			var lost interface{ LeaseLost() bool }
			require.True(t, errors.As(err, &lost))
			require.Equal(t, tc.lost, lost.LeaseLost())
		})
	}
}

func TestManifestRecebeHashEInstrucaoDeRessincronizacao(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		require.Equal(t, "/api/v1/edge/raw-manifests", r.URL.Path)
		var body map[string]json.RawMessage
		require.NoError(t, json.NewDecoder(r.Body).Decode(&body))
		require.JSONEq(t, `"job-1"`, string(body["job_id"]))
		require.JSONEq(t, `7`, string(body["fencing_token"]))
		require.JSONEq(t, `{"files":[]}`, string(body["manifest"]))
		w.WriteHeader(http.StatusConflict)
		_, _ = w.Write([]byte(`{"manifest_sha256":"hash","full_resync_required":true,` +
			`"reason":"fallback","detail":"lease_lost"}`))
	}))
	defer srv.Close()
	client := New(srv.URL, srv.Client(), "", "")

	response, err := client.SendRawManifest(context.Background(), queue.Envelope{
		JobID: "job-1", FencingToken: 7, ManifestJSON: []byte(`{"files":[]}`),
	})

	require.NoError(t, err)
	require.Equal(t, http.StatusConflict, response.StatusCode)
	require.Equal(t, "hash", response.ManifestSHA256)
	require.True(t, response.ForceFull)
	require.Equal(t, "lease_lost", response.Reason)
}

func TestUploadURLRejeitaDestinoForaDaAPI(t *testing.T) {
	client := New("https://api.example", nil, "", "")
	for _, path := range []string{"https://attacker.example/x", "/external/object", "%"} {
		_, err := client.UploadURL(path)
		require.ErrorContains(t, err, "raw_upload_path=invalid")
	}
	url, err := client.UploadURL("/api/v1/edge/jobs/job-1/raw-object")
	require.NoError(t, err)
	require.Equal(t, "https://api.example/api/v1/edge/jobs/job-1/raw-object", url)
}

func TestHeartbeatPropagaErroDeTransporteERespostaInvalida(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("not-json"))
	}))
	client := New(srv.URL, srv.Client(), "", "")
	_, err := client.Heartbeat(context.Background(), "job-1", 7)
	require.Error(t, err)
	srv.Close()
	_, err = client.Heartbeat(context.Background(), "job-1", 7)
	require.Error(t, err)
}
