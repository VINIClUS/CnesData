package apiclient_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/cnesdata/dumpagent/internal/apiclient"
)

func BenchmarkSendRawManifest(b *testing.B) {
	body := []byte(`{"manifest_sha256":"` + strings.Repeat("b", 64) + `",` +
		`"full_resync_required":false}`)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(body)
	}))
	defer srv.Close()

	adapter, err := apiclient.NewAdapter(apiclient.AdapterConfig{
		BaseURL: srv.URL, TenantID: "354130", MachineID: "machine-1",
	})
	if err != nil {
		b.Fatal(err)
	}
	ctx := context.Background()
	env := rawEnvelope()
	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if _, err := adapter.SendRawManifest(ctx, env); err != nil {
			b.Fatal(err)
		}
	}
}
