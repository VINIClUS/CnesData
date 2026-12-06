package worker

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"runtime/debug"
	"strings"

	"github.com/cnesdata/dumpagent/internal/delta"
	"github.com/cnesdata/dumpagent/internal/extractor"
	"github.com/cnesdata/dumpagent/internal/manifest"
	"github.com/cnesdata/dumpagent/internal/queue"
	"github.com/cnesdata/dumpagent/internal/upload"
)

// Job payload executado pelo executor.
type Job struct {
	ID           string
	TenantID     string
	UploadURL    string
	ObjectKey    string
	Params       extractor.ExtractionParams
	Sha256       string
	RowCount     int
	FencingToken uint64
	Attempt      int
	RawRequest   *manifest.BuildRequest
}

// JobExecutor executa 1 job raw end-to-end: extração → spool → upload.
type JobExecutor struct {
	DB                *sql.DB
	DeltaStore        *delta.Store
	RawExtract        func(context.Context, Job) ([]delta.Row, error)
	RawPayload        func(context.Context, Job) (RawPayload, error)
	RawUploader       upload.RawUploader
	RawOutbox         EnvelopeOutbox
	RawSpoolDirectory string
}

// RunRaw prepara o manifesto durável e envia o Parquet sem confirmar estado.
func (e *JobExecutor) RunRaw(ctx context.Context, job *Job) (sizeBytes int64, err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			sizeBytes = 0
			err = fmt.Errorf("panic in RunRaw: %v\n%s", recovered, debug.Stack())
		}
	}()
	if size, replay, err := e.replayRaw(job); replay || err != nil {
		return size, err
	}
	ref := delta.PendingRef{SourceKey: rawSourceKey(job),
		JobID: job.ID, FencingToken: job.FencingToken}
	if err := e.reconcileRawState(ref); err != nil {
		return 0, err
	}
	cycle, err := e.prepareRaw(ctx, job)
	if err != nil {
		return 0, err
	}
	spool, err := upload.PrepareRawSpool(ctx, e.RawSpoolDirectory, cycle.write)
	if err != nil {
		return 0, err
	}
	cycle.spoolName, cycle.uploadURL = spool.Name, job.UploadURL
	cycle.request.SizeBytes, cycle.request.ObjectSHA256 = spool.SizeBytes, spool.SHA256
	raw, err := manifest.Build(cycle.request)
	if err != nil {
		return 0, removeUnpersistedRawSpool(e.RawSpoolDirectory, spool.Name, err)
	}
	if err := e.enqueueRaw(cycle, raw); err != nil {
		return 0, removeUnpersistedRawSpool(e.RawSpoolDirectory, spool.Name, err)
	}
	size, err := upload.PutRawSpool(ctx, e.RawUploader, upload.RawSpoolUpload{
		Directory: e.RawSpoolDirectory, Name: spool.Name, URL: job.UploadURL,
		FencingToken: job.FencingToken, Manifest: raw})
	if err != nil {
		return 0, err
	}
	job.Sha256, job.ObjectKey, job.RowCount = spool.SHA256, raw.ObjectKey, int(raw.RowCount)
	return size, nil
}

func removeUnpersistedRawSpool(directory, name string, cause error) error {
	return errors.Join(cause, upload.RemoveRawSpool(directory, name))
}

func (e *JobExecutor) reconcileRawState(current delta.PendingRef) error {
	if e.RawOutbox == nil || e.DeltaStore == nil || e.RawSpoolDirectory == "" {
		return errors.New("raw_executor=unconfigured")
	}
	items, err := allEnvelopeItems(e.RawOutbox)
	if err != nil {
		return err
	}
	refs, retained := retainedRawState(current, items)
	if _, err := e.DeltaStore.ReconcileRawPending(refs); err != nil {
		return err
	}
	return reconcileRawSpoolFiles(e.RawSpoolDirectory, retained)
}

func retainedRawState(current delta.PendingRef,
	items []queue.Item,
) ([]delta.PendingRef, map[string]bool) {
	refs := []delta.PendingRef{current}
	spools := make(map[string]bool, len(items))
	for _, item := range items {
		if item.Envelope.Type == queue.TypeRawManifest {
			spools[item.Envelope.SpoolName] = true
			refs = append(refs, pendingRef(item.Envelope))
		}
	}
	return refs, spools
}

func reconcileRawSpoolFiles(directory string, retained map[string]bool) error {
	entries, err := os.ReadDir(directory)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || !strings.HasPrefix(name, "raw-") ||
			!strings.HasSuffix(name, ".parquet") || retained[name] {
			continue
		}
		if err := upload.RemoveRawSpool(directory, name); err != nil {
			return err
		}
	}
	return nil
}

// deltaKeyFromParams mapeia ExtractionParams.Intent (ex: "profissionais",
// "sihd_producao") para o par (Source, Intent) esperado pelos profiles
// delta. Competencia passa direto.
func deltaKeyFromParams(p extractor.ExtractionParams) delta.SourceKey {
	src, intent := splitIntent(p.Intent)
	return delta.SourceKey{
		Source:      src,
		Intent:      intent,
		Competencia: p.Competencia,
	}
}

// splitIntent reparte o intent do agent no par (source, intent) da chave do
// delta store. job.Params.Intent pode vir prefixado ("cnes_estabelecimentos")
// ou bare, por isso normaliza via canonicalIntent. sihd_producao é a única
// irregularidade real: a chave SIHD usa o intent "aih", não "producao".
func splitIntent(intent string) (source, base string) {
	switch canonicalIntent(intent) {
	case extractor.IntentCnesProfissionais:
		return "cnes", "profissionais"
	case extractor.IntentCnesEstabelecimentos:
		return "cnes", "estabelecimentos"
	case extractor.IntentCnesEquipes:
		return "cnes", "equipes"
	case extractor.IntentSihdProducao:
		return "sihd", "aih"
	}
	if i := strings.Index(intent, "_"); i > 0 {
		return intent[:i], intent[i+1:]
	}
	return "", intent
}
