package worker

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/cnesdata/dumpagent/internal/audit"
	"github.com/cnesdata/dumpagent/internal/delta"
	"github.com/cnesdata/dumpagent/internal/manifest"
	"github.com/cnesdata/dumpagent/internal/obs"
	"github.com/cnesdata/dumpagent/internal/queue"
	"github.com/cnesdata/dumpagent/internal/upload"
)

// RawManifestResponse contém o acknowledgement tipado do servidor.
type RawManifestResponse struct {
	StatusCode     int
	ManifestSHA256 string
	ForceFull      bool
	Reason         string
}

// RawManifestClient envia a identidade imutável do manifesto persistido.
type RawManifestClient interface {
	SendRawManifest(context.Context, queue.Envelope) (RawManifestResponse, error)
}

// RawDrainer confirma estado durável antes de remover manifests da fila.
type RawDrainer struct {
	client         RawManifestClient
	store          *delta.Store
	SpoolDirectory string
	Uploader       upload.RawUploader
	AuditLogger    *audit.Logger
}

var errObsoleteRawAttempt = errors.New("raw_attempt=obsolete")

// NewRawDrainer constrói o drainer sem depender da composição do serviço.
func NewRawDrainer(client RawManifestClient, store *delta.Store) *RawDrainer {
	return &RawDrainer{client: client, store: store}
}

// Drain envia um lote de envelopes e conserva qualquer falha para replay.
func (d *RawDrainer) Drain(ctx context.Context, out EnvelopeOutbox) error {
	items, err := out.Peek(drainBatchSize)
	if err != nil {
		return err
	}
	for _, item := range items {
		if err := ctx.Err(); err != nil {
			return err
		}
		if item.Envelope.Type != queue.TypeRawManifest {
			if err := discardLegacyEnvelope(out, item); err != nil {
				return err
			}
			continue
		}
		if err := d.deliverRaw(ctx, out, item); err != nil {
			return err
		}
	}
	return nil
}

// discardLegacyEnvelope drops envelopes persisted by the retired /api/v1/jobs
// protocol: the server no longer accepts them, so replay can never succeed.
func discardLegacyEnvelope(out EnvelopeOutbox, item queue.Item) error {
	if err := out.Delete(item.Key); err != nil {
		return err
	}
	slog.Warn("outbox_legacy_envelope_discarded",
		"type", string(item.Envelope.Type), "job_uuid", item.Envelope.JobUUID)
	return nil
}

func (d *RawDrainer) deliverRaw(ctx context.Context, out EnvelopeOutbox, item queue.Item) error {
	raw, err := decodeRawEnvelope(item.Envelope)
	if err != nil {
		return err
	}
	terminal, err := out.RawTerminal(item.Key)
	if err != nil {
		return err
	}
	if !terminal {
		recordRawStage(d.AuditLogger, out, item, audit.LifecycleExtracted)
		stage, err := d.uploadAndConfirm(ctx, out, item, raw)
		if errors.Is(err, errObsoleteRawAttempt) {
			stage, err = audit.LifecycleAborted, d.dropObsoletePending(out, item)
		}
		if err != nil {
			return err
		}
		recordRawStage(d.AuditLogger, out, item, stage)
		if err := out.MarkRawTerminal(item.Key); err != nil {
			return err
		}
	}
	return d.cleanupRawTerminal(out, item)
}

func (d *RawDrainer) cleanupRawTerminal(out EnvelopeOutbox, item queue.Item) error {
	if err := upload.RemoveRawSpool(d.SpoolDirectory, item.Envelope.SpoolName); err != nil {
		return err
	}
	return out.Delete(item.Key)
}

func (d *RawDrainer) dropObsoletePending(out EnvelopeOutbox, item queue.Item) error {
	items, err := allEnvelopeItems(out)
	if err != nil {
		return err
	}
	refs := make([]delta.PendingRef, 0, len(items))
	for _, queued := range items {
		if queued.Envelope.Type == queue.TypeRawManifest &&
			!bytes.Equal(queued.Key, item.Key) {
			refs = append(refs, pendingRef(queued.Envelope))
		}
	}
	if _, err := d.store.ReconcileRawPending(refs); err != nil {
		return err
	}
	return nil
}

func (d *RawDrainer) uploadAndConfirm(ctx context.Context,
	out EnvelopeOutbox, item queue.Item, raw manifest.Raw,
) (audit.Lifecycle, error) {
	env := item.Envelope
	_, err := upload.PutRawSpool(ctx, d.Uploader, upload.RawSpoolUpload{
		Directory: d.SpoolDirectory, Name: env.SpoolName, URL: env.UploadURL,
		FencingToken: env.FencingToken, Manifest: raw})
	if err != nil {
		if obsoleteRawUpload(err) {
			return audit.LifecycleUnknown, errObsoleteRawAttempt
		}
		return audit.LifecycleUnknown, err
	}
	recordRawStage(d.AuditLogger, out, item, audit.LifecycleUploaded)
	return d.confirm(ctx, env)
}

func (d *RawDrainer) confirm(ctx context.Context, env queue.Envelope) (audit.Lifecycle, error) {
	raw, err := decodeRawEnvelope(env)
	if err != nil {
		return audit.LifecycleUnknown, err
	}
	if d.client == nil || d.store == nil {
		return audit.LifecycleUnknown, errors.New("raw_drainer=unconfigured")
	}
	callCtx, cancel := context.WithTimeout(ctx, dispatchTimeout)
	defer cancel()
	response, err := d.client.SendRawManifest(callCtx, env)
	if err != nil {
		return audit.LifecycleUnknown, err
	}
	ref := pendingRef(env)
	if successfulRawResponse(response) {
		return audit.LifecycleCommitted, d.store.ConfirmPending(ref, raw, response.ManifestSHA256)
	}
	if resyncRawResponse(response, env) {
		return audit.LifecycleAborted, d.store.RequireFull(ref, response.Reason)
	}
	if response.StatusCode == http.StatusConflict && obsoleteRawDetail(response.Reason) {
		return audit.LifecycleUnknown, errObsoleteRawAttempt
	}
	return audit.LifecycleUnknown,
		fmt.Errorf("raw_ack=invalid_or_retryable status=%d", response.StatusCode)
}

func obsoleteRawUpload(err error) bool {
	var httpErr *obs.HTTPError
	if !errors.As(err, &httpErr) || httpErr.StatusCode != http.StatusConflict {
		return false
	}
	var response struct {
		Detail string `json:"detail"`
	}
	return json.Unmarshal([]byte(httpErr.Body), &response) == nil &&
		obsoleteRawDetail(response.Detail)
}

func obsoleteRawDetail(detail string) bool {
	switch detail {
	case "job_fence_rejected", "job_owner_lost", "job_lease_expired", "job_not_leased":
		return true
	}
	return false
}

func successfulRawResponse(response RawManifestResponse) bool {
	return response.StatusCode >= 200 && response.StatusCode < 300 &&
		!response.ForceFull && response.Reason == ""
}

func resyncRawResponse(response RawManifestResponse, env queue.Envelope) bool {
	return response.StatusCode == http.StatusConflict && response.ForceFull &&
		strings.TrimSpace(response.Reason) != "" && response.ManifestSHA256 == env.ManifestSHA256
}

func decodeRawEnvelope(env queue.Envelope) (manifest.Raw, error) {
	var raw manifest.Raw
	if err := json.Unmarshal(env.ManifestJSON, &raw); err != nil {
		return raw, errors.New("raw_manifest=json_invalid")
	}
	canonical, err := manifest.CanonicalJSON(raw)
	if err != nil {
		return raw, err
	}
	hash, err := manifest.SHA256(raw)
	if err != nil {
		return raw, err
	}
	if raw.ManifestID != env.JobID ||
		(raw.SnapshotID != env.JobID &&
			raw.SnapshotID != manifest.FencedSnapshotID(env.JobID, env.FencingToken)) ||
		env.FencingToken == 0 || hash != env.ManifestSHA256 ||
		!bytes.Equal(canonical, env.ManifestJSON) {
		return raw, errors.New("raw_manifest=identity_invalid")
	}
	return raw, validateRawScope(env.SourceKey, raw)
}

func pendingRef(env queue.Envelope) delta.PendingRef {
	return delta.PendingRef{SourceKey: env.SourceKey, JobID: env.JobID, FencingToken: env.FencingToken}
}

const (
	drainBatchSize  = 20
	dispatchTimeout = 30 * time.Second
)
