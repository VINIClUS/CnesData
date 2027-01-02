package main

import (
	"context"
	"database/sql"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/cnesdata/dumpagent/internal/breaker"
	"github.com/cnesdata/dumpagent/internal/delta"
	"github.com/cnesdata/dumpagent/internal/extractor"
	"github.com/cnesdata/dumpagent/internal/manifest"
	"github.com/cnesdata/dumpagent/internal/obs"
	"github.com/cnesdata/dumpagent/internal/queue"
	"github.com/cnesdata/dumpagent/internal/rawclient"
	"github.com/cnesdata/dumpagent/internal/secrets"
	"github.com/cnesdata/dumpagent/internal/upload"
	"github.com/cnesdata/dumpagent/internal/worker"
)

type rawRun struct {
	client  *rawclient.Client
	leases  *rawclient.Client
	outbox  *queue.Outbox
	exe     *worker.JobExecutor
	drainer *worker.RawDrainer
	tenant  string
}

type rawDatabases struct {
	cnes *sql.DB
	sihd *sql.DB
	bpa  *sql.DB
	sia  string
}

func rawJobFromClaim(
	client *rawclient.Client, tenant string, claim rawclient.Claim,
) (*worker.Job, error) {
	if !manifest.ValidRawPair(manifest.SourceType(claim.SourceType), claim.FileSubtype) ||
		claim.FencingToken == 0 || claim.AgentID == "" {
		return nil, fmt.Errorf("raw_claim=invalid")
	}
	url, err := client.UploadURL(claim.RawUploadPath)
	if err != nil {
		return nil, err
	}
	intent, schemaVersion := strings.ToLower(claim.FileSubtype), "1"
	if claim.SourceType == string(manifest.SourceTypeCNESLocal) {
		intent, schemaVersion = extractor.IntentCnesProfissionais, "2"
	}
	return &worker.Job{
		ID: claim.JobID, TenantID: tenant, UploadURL: url,
		FencingToken: claim.FencingToken, Attempt: claim.Attempt, LeaseUntil: claim.LeaseUntil,
		Params: extractor.ExtractionParams{
			Intent: intent, Competencia: strings.ReplaceAll(claim.Competencia, "-", ""),
			CodMunGest: envOr("COD_MUN_IBGE", tenant),
		},
		RawRequest: &manifest.BuildRequest{
			SourceType:  manifest.SourceType(claim.SourceType),
			FileSubtype: claim.FileSubtype, Competencia: claim.Competencia,
			AgentID: claim.AgentID, AgentVersion: Version, SchemaVersion: schemaVersion,
			SnapshotMode: manifest.SnapshotMode(claim.SnapshotMode),
			CreatedAt:    time.Now().UTC().Truncate(time.Microsecond),
		},
	}, nil
}

func runRawForeground(ctx context.Context, boot runBootConfig) int {
	paths, cnesPassword, ok := resolveBootConfig(boot.appData, boot.flags)
	if !ok {
		return 1
	}
	cnesDB, err := openFirebird(paths.CNES, cnesPassword)
	if err != nil {
		slog.Error("raw_cnes_open", "err", err.Error())
		return 1
	}
	defer cnesDB.Close()
	sihdDB, bpaDB := openOptionalRawDBs(boot.appData, paths)
	if sihdDB != nil {
		defer sihdDB.Close()
	}
	if bpaDB != nil {
		defer bpaDB.Close()
	}
	run, closeRun, err := prepareRawRun(boot, rawDatabases{cnesDB, sihdDB, bpaDB, paths.SIADir})
	if err != nil {
		slog.Error("raw_run_init", "err", err.Error())
		return 1
	}
	defer closeRun()
	if err := run.drainer.Drain(ctx, run.outbox); err != nil {
		slog.Warn("raw_replay_pending", "err", err.Error())
	}
	return run.loop(ctx)
}

func openOptionalRawDBs(appData string, paths PathConfig) (*sql.DB, *sql.DB) {
	store := secrets.NewStore(filepath.Join(appData, "secrets"))
	var sihd, bpa *sql.DB
	if paths.SIHD.DatabasePath != "" {
		pw, _, err := ResolvePassword("sihd", paths.SIHD.User, os.Getenv, store.Load)
		if err == nil {
			sihd, err = openFirebird(paths.SIHD, pw)
		}
		if err != nil {
			slog.Error("raw_sihd_open", "err", err.Error())
		}
	}
	if paths.BPA.DatabasePath != "" {
		pw, _, err := ResolvePassword("bpa", paths.BPA.User, os.Getenv, store.Load)
		if err == nil {
			bpa, err = openFirebird(paths.BPA, pw)
		}
		if err != nil {
			slog.Error("raw_bpa_open", "err", err.Error())
		}
	}
	return sihd, bpa
}

func prepareRawRun(
	boot runBootConfig, db rawDatabases,
) (rawRun, func(), error) {
	tenant := os.Getenv("TENANT_ID")
	if tenant == "" {
		return rawRun{}, nil, fmt.Errorf("env_required var=TENANT_ID")
	}
	apiURL := envOr("CENTRAL_API_URL", "http://localhost:8000")
	apiHTTP, uploadHTTP := guardedClients(httpClientFor(boot.mtls))
	client := rawclient.New(apiURL, apiHTTP)
	outbox, err := queue.Open(filepath.Join(boot.appData, "queue", "outbox.db"))
	if err != nil {
		return rawRun{}, nil, err
	}
	store := openDeltaStore(boot.appData)
	if store == nil {
		_ = outbox.Close()
		return rawRun{}, nil, fmt.Errorf("raw_delta_store=unavailable")
	}
	spoolDir := filepath.Join(boot.appData, "queue", "raw-spool")
	exe := &worker.JobExecutor{
		DB: db.cnes, DeltaStore: store, RawOutbox: outbox,
		RawSpoolDirectory: spoolDir, RawUploader: upload.NewHTTP(uploadHTTP),
		RawPayload: worker.NewRawPayloadExtractor(worker.RawSourcesConfig{
			SIHD: db.sihd, BPA: db.bpa, SIADir: db.sia,
		}),
		RawExtract:  rawCnesExtractor(db.cnes),
		AuditLogger: newAuditLogger(boot.appData, boot.machineID, tenant),
	}
	drainer := worker.NewRawDrainer(client, store)
	drainer.SpoolDirectory = spoolDir
	drainer.Uploader = upload.NewHTTP(uploadHTTP)
	drainer.AuditLogger = exe.AuditLogger
	leases := rawclient.New(apiURL, httpClientFor(boot.mtls))
	return rawRun{client, leases, outbox, exe, drainer, tenant}, func() {
		_ = store.Close()
		_ = outbox.Close()
	}, nil
}

// Um único breaker: claim e manifesto o movem pela resposta, o upload só por erro de rede.
// O heartbeat usa um cliente sem ele.
func guardedClients(base *http.Client) (api, upload *http.Client) {
	if base == nil {
		base = http.DefaultClient
	}
	shared := breaker.New(apiBreakerThreshold, apiBreakerReset, "central_api")
	apiClient, uploadClient := *base, *base
	apiClient.Transport = breaker.Transport(shared, base.Transport)
	uploadClient.Transport = breaker.UploadTransport(shared, base.Transport)
	return &apiClient, &uploadClient
}

func rawCnesExtractor(db *sql.DB) func(context.Context, worker.Job) ([]delta.Row, error) {
	return func(ctx context.Context, job worker.Job) ([]delta.Row, error) {
		conn, err := db.Conn(ctx)
		if err != nil {
			return nil, err
		}
		defer conn.Close()
		rows := make(chan extractor.CnesProfissionalRow, 128)
		result := obs.SafeGo(func() error {
			defer close(rows)
			return extractor.ExtractCnesProfissionais(ctx, conn, job.Params, rows)
		}, "raw_cnes_extract")
		var output []delta.Row
		for row := range rows {
			output = append(output, worker.CnesRawRow(row))
		}
		return output, <-result
	}
}

const (
	rawLeaseFloor   = 5 * time.Second
	rawLeaseCeiling = 60 * time.Second
	rawSettlePause  = 5 * time.Second

	apiBreakerThreshold = 5
	apiBreakerReset     = time.Minute
)

func (r rawRun) loop(ctx context.Context) int {
	for ctx.Err() == nil {
		jobs := r.claimBatch(ctx)
		if len(jobs) > 0 {
			r.processBatch(jobs)
			r.exe.SettleRaw(ctx, r.drain, jobs, rawSettlePause)
		}
		if err := r.drain(ctx); err != nil {
			slog.Warn("raw_drain_pending", "err", err.Error())
		}
		if !sleepCancellable(ctx, rawSettlePause) {
			break
		}
	}
	return 0
}

func (r rawRun) drain(ctx context.Context) error {
	return r.drainer.Drain(ctx, r.outbox)
}

func (r rawRun) claimBatch(ctx context.Context) []worker.LeasedJob {
	lease := worker.RawLease{Renewer: r.leases, Floor: rawLeaseFloor, Ceiling: rawLeaseCeiling}
	var jobs []worker.LeasedJob
	for len(jobs) < 10 {
		claim, err := r.client.Next(ctx)
		if err != nil {
			slog.Warn("raw_claim_failed", "err", err.Error())
			break
		}
		if claim == nil {
			break
		}
		job, err := rawJobFromClaim(r.client, r.tenant, *claim)
		if err != nil {
			slog.Error("raw_claim_invalid", "err", err.Error())
			continue
		}
		jobCtx, stop := lease.Keep(ctx, job)
		jobs = append(jobs, worker.LeasedJob{Job: job, Ctx: jobCtx, Stop: stop})
	}
	return jobs
}

func (r rawRun) processBatch(jobs []worker.LeasedJob) {
	sort.Slice(jobs, func(i, j int) bool {
		left, right := jobs[i].Job.RawRequest, jobs[j].Job.RawRequest
		if left.SourceType != right.SourceType {
			return left.SourceType < right.SourceType
		}
		if left.Competencia != right.Competencia {
			return left.Competencia < right.Competencia
		}
		return left.FileSubtype < right.FileSubtype
	})
	for _, leased := range jobs {
		job := leased.Job
		if _, err := r.exe.RunRawSource(leased.Ctx, []*worker.Job{job}); err != nil {
			slog.Error("raw_source_failed", "source", job.RawRequest.SourceType,
				"err", err.Error())
		}
	}
}
