package apiclient

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"

	"github.com/cnesdata/dumpagent/internal/queue"
	"github.com/cnesdata/dumpagent/internal/worker"
)

// Adapter implementa worker.RawManifestClient sobre ClientWithResponses gerado.
type Adapter struct {
	Inner        *ClientWithResponses
	TenantID     string
	MachineID    string
	AgentVersion string
}

// AdapterConfig agrupa os parâmetros de construção do Adapter. Existe para
// caber AgentVersion (main.Version, via -X ldflags) sem estourar o limite
// de 4 parâmetros de NewAdapter.
type AdapterConfig struct {
	BaseURL      string
	TenantID     string
	MachineID    string
	AgentVersion string
	HTTPClient   *http.Client
}

// NewAdapter cria Adapter com editors X-Tenant-Id / X-Machine-Id.
// AgentVersion resolve, em ordem: env AGENT_VERSION > cfg.AgentVersion > "dev"
// — a env var continua vencendo para permitir override manual em campo.
func NewAdapter(cfg AdapterConfig) (*Adapter, error) {
	if cfg.TenantID == "" {
		return nil, fmt.Errorf("tenant_id_required")
	}
	if cfg.MachineID == "" {
		return nil, fmt.Errorf("machine_id_required")
	}
	editors := []RequestEditorFn{WithTenantID(cfg.TenantID), WithMachineID(cfg.MachineID)}
	opts := []ClientOption{WithRequestEditorFn(combineEditors(editors))}
	if cfg.HTTPClient != nil {
		opts = append([]ClientOption{WithHTTPClient(cfg.HTTPClient)}, opts...)
	}
	inner, err := NewClientWithResponses(cfg.BaseURL, opts...)
	if err != nil {
		return nil, err
	}
	configuredVersion := cfg.AgentVersion
	if configuredVersion == "" {
		configuredVersion = "dev"
	}
	return &Adapter{
		Inner: inner, TenantID: cfg.TenantID, MachineID: cfg.MachineID,
		AgentVersion: envOr("AGENT_VERSION", configuredVersion),
	}, nil
}

func combineEditors(eds []RequestEditorFn) RequestEditorFn {
	return func(ctx context.Context, req *http.Request) error {
		for _, ed := range eds {
			if err := ed(ctx, req); err != nil {
				return err
			}
		}
		return nil
	}
}

func envOr(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

// rawSubmission espelha RawManifestSubmission preservando os bytes canônicos
// persistidos no envelope: reserializar o manifesto poderia divergir do digest
// que o servidor recalcula.
type rawSubmission struct {
	JobId        string          `json:"job_id"`
	FencingToken uint64          `json:"fencing_token"`
	Manifest     json.RawMessage `json:"manifest"`
}

// SendRawManifest implementa worker.RawManifestClient sobre a rota Edge gerada.
// Usa exclusivamente a identidade durável do envelope — nunca rederiva job,
// fence ou manifesto a partir do estado mutável do processo durante um retry.
func (a *Adapter) SendRawManifest(
	ctx context.Context, env queue.Envelope,
) (worker.RawManifestResponse, error) {
	body, err := json.Marshal(rawSubmission{
		JobId:        env.JobID,
		FencingToken: env.FencingToken,
		Manifest:     json.RawMessage(env.ManifestJSON),
	})
	if err != nil {
		return worker.RawManifestResponse{}, err
	}
	resp, err := a.Inner.RegisterRawManifestApiV1EdgeRawManifestsPostWithBodyWithResponse(
		ctx, "application/json", bytes.NewReader(body),
	)
	if err != nil {
		return worker.RawManifestResponse{}, err
	}
	return rawManifestAck(resp), nil
}

func rawManifestAck(
	resp *RegisterRawManifestApiV1EdgeRawManifestsPostResponse,
) worker.RawManifestResponse {
	ack := worker.RawManifestResponse{StatusCode: resp.StatusCode()}
	if resp.JSON200 != nil {
		ack.ManifestSHA256 = resp.JSON200.ManifestSha256
		ack.ForceFull = resp.JSON200.FullResyncRequired
		ack.Reason = derefString(resp.JSON200.Reason)
		return ack
	}
	if resp.JSON409 == nil {
		return ack
	}
	conflict, err := resp.JSON409.AsRawManifestResponse()
	if err != nil || conflict.ManifestSha256 == "" {
		return ack
	}
	ack.ManifestSHA256 = conflict.ManifestSha256
	ack.ForceFull = conflict.FullResyncRequired
	ack.Reason = derefString(conflict.Reason)
	return ack
}

func derefString(value *string) string {
	if value == nil {
		return ""
	}
	return *value
}
