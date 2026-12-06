// Package queue — bbolt-backed persistent outbox.
package queue

import (
	"time"

	"github.com/cnesdata/dumpagent/internal/delta"
)

// EnvelopeType discriminates persisted outbound API calls.
type EnvelopeType string

// TypeRawManifest is the only envelope type the agent still produces; any
// other persisted type comes from the retired /api/v1/jobs protocol.
const TypeRawManifest EnvelopeType = "raw_manifest"

// Envelope is a raw manifest submission persisted in the outbox.
// JobUUID is only read back from envelopes persisted by the retired
// protocol, to identify them when they are discarded.
type Envelope struct {
	Type           EnvelopeType    `json:"type"`
	JobUUID        string          `json:"job_uuid,omitempty"`
	EnqueuedAt     time.Time       `json:"enqueued_at"`
	JobID          string          `json:"job_id,omitempty"`
	FencingToken   uint64          `json:"fencing_token,omitempty"`
	SourceKey      delta.SourceKey `json:"source_key,omitzero"`
	ManifestJSON   []byte          `json:"manifest_json,omitempty"`
	ManifestSHA256 string          `json:"manifest_sha256,omitempty"`
	SpoolName      string          `json:"spool_name,omitempty"`
	UploadURL      string          `json:"upload_url,omitempty"`
}
