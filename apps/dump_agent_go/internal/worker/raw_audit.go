package worker

import (
	"log/slog"

	"github.com/cnesdata/dumpagent/internal/audit"
	"github.com/cnesdata/dumpagent/internal/delta"
	"github.com/cnesdata/dumpagent/internal/queue"
)

func (e *JobExecutor) auditRaw(ref delta.PendingRef, stage audit.Lifecycle) {
	if e.AuditLogger == nil {
		return
	}
	item, found, err := findRawItem(e.RawOutbox, ref)
	if err != nil || !found {
		slog.Warn("audit_envelope_unavailable", "job_id", ref.JobID, "found", found, "err", err)
		return
	}
	recordRawStage(e.AuditLogger, e.RawOutbox, item, stage)
}

// Grava cada transição uma vez por envelope; committed e aborted são finais. Falha da
// trilha só é logada, para nunca reter a entrega, e a transição é tentada no próximo drain.
func recordRawStage(
	logger *audit.Logger, out EnvelopeOutbox, item queue.Item, stage audit.Lifecycle,
) {
	if logger == nil {
		return
	}
	raw, err := decodeRawEnvelope(item.Envelope)
	if err != nil {
		slog.Warn("audit_envelope_invalid", "job_id", item.Envelope.JobID, "err", err.Error())
		return
	}
	key := item.Envelope.SourceKey
	event := audit.Event{Source: key.Source, Intent: key.Intent, Competencia: key.Competencia,
		TenantID: raw.TenantID, ExtractionID: raw.SnapshotID, JobID: item.Envelope.JobID,
		SHA256: raw.ObjectSHA256, SizeBytes: raw.SizeBytes, Lifecycle: stage}
	err = out.UpdateRawStage(item.Key, func(current uint8) uint8 {
		if audit.Lifecycle(current) >= min(stage, audit.LifecycleCommitted) ||
			!appendAuditEvent(logger, event) {
			return current
		}
		return uint8(stage) //nolint:gosec // Lifecycle tem cinco valores.
	})
	if err != nil {
		slog.Warn("audit_stage_failed", "job_id", item.Envelope.JobID, "err", err.Error())
	}
}
