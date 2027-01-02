package worker

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"path/filepath"
	"testing"
	"time"

	"github.com/cnesdata/dumpagent/internal/delta"
	"github.com/cnesdata/dumpagent/internal/extractor"
	"github.com/cnesdata/dumpagent/internal/manifest"
	"github.com/cnesdata/dumpagent/internal/queue"
	"github.com/cnesdata/dumpagent/internal/secrets"
	"github.com/cnesdata/dumpagent/internal/upload"
	"github.com/cnesdata/dumpagent/internal/writer"
	pq "github.com/parquet-go/parquet-go"
	"github.com/stretchr/testify/require"
)

// Frozen copy of the schema 1 columns written by agents before the raw v2.
//
//nolint:misspell // NOME_PROFISSIONAL is a frozen CNES field name.
var rawV1Columns = []writer.RawColumn{
	{Name: "CPF"}, {Name: "CNS"}, {Name: "NOME_PROFISSIONAL"}, {Name: "NOME_SOCIAL"},
	{Name: "SEXO"}, {Name: "CBO"}, {Name: "CNES"}, {Name: "TIPO_VINCULO"}, {Name: "SUS"},
	{Name: "CH_TOTAL", Kind: writer.RawInt64}, {Name: "CH_AMBULATORIAL", Kind: writer.RawInt64},
	{Name: "CH_OUTRAS", Kind: writer.RawInt64}, {Name: "CH_HOSPITALAR", Kind: writer.RawInt64},
	{Name: "FONTE"},
}

func rawV1Row() delta.Row {
	row := upgradedRow()
	delete(row, "ESTABELECIMENTO")
	delete(row, "TIPO_UNIDADE")
	return row
}

func upgradedRow() delta.Row {
	return CnesRawRow(extractor.CnesProfissionalRow{CPFProf: "90000000001", NomeProf: "TESTE",
		CodCBO: "225125", IndVinc: "010101", TPSUSNaoSUS: "S", CargaHorariaTotal: 40,
		CGHoraAmb: 40, CNES: new("0000001"), NomeFanta: "UBS TESTE", TPUnidID: new("02")})
}

func rawV1Hashes(t *testing.T) map[string][32]byte {
	t.Helper()
	names := make([]string, len(rawV1Columns))
	for i, column := range rawV1Columns {
		names[i] = column.Name
	}
	key, err := json.Marshal(rawRowKey{rawIdentityKey(rawV1Row()), 0})
	require.NoError(t, err)
	return map[string][32]byte{string(key): delta.Hash(rawV1Row(), names)}
}

func cnesRequest(schema string, mode manifest.SnapshotMode) manifest.BuildRequest {
	return manifest.BuildRequest{SourceType: manifest.SourceTypeCNESLocal,
		FileSubtype: "CNES_VINCULO", Competencia: "2026-01", AgentID: "agent",
		AgentVersion: "1", SchemaVersion: schema, SnapshotMode: mode,
		CreatedAt: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
}

// newRawV1Fixture deixa no disco o que o agente anterior gravaria: envelope, spool e pendente.
func newRawV1Fixture(t *testing.T) (rawDrainFixture, []byte) {
	t.Helper()
	dir := t.TempDir()
	f := rawDrainFixture{storePath: filepath.Join(dir, "delta.db"),
		outPath: filepath.Join(dir, "outbox.db"), spoolDirectory: filepath.Join(dir, "spool"),
		ref: delta.PendingRef{JobID: "v1-job", FencingToken: 2, SourceKey: delta.SourceKey{
			Source: "cnes", Intent: "profissionais", Competencia: "202601"}}}
	var payload bytes.Buffer
	require.NoError(t, writer.WriteRawTableParquet(&payload, rawV1Columns, []delta.Row{rawV1Row()}))
	spool, err := upload.PrepareRawSpool(context.Background(), f.spoolDirectory,
		func(dst io.Writer) error {
			_, err := dst.Write(payload.Bytes())
			return err
		})
	require.NoError(t, err)
	request := cnesRequest("1", manifest.SnapshotModeFull)
	request.JobID, request.TenantID, request.RowCount = f.ref.JobID, "tenant", 1
	request.ObjectSHA256, request.SizeBytes = spool.SHA256, spool.SizeBytes
	f.raw, err = manifest.Build(request)
	require.NoError(t, err)
	f.env = rawEnvelope(t, f.ref, f.raw)
	f.env.SpoolName, f.env.UploadURL = spool.Name, "upload"
	f.store, err = delta.Open(f.storePath, secrets.NewStore(dir))
	require.NoError(t, err)
	f.out, err = queue.Open(f.outPath)
	require.NoError(t, err)
	stageRawHashes(t, f.store, f.ref, rawV1Hashes(t))
	require.NoError(t, f.out.Append(f.env))
	reopenRawFixture(t, &f)
	return f, payload.Bytes()
}

// schemaGuardClient responde como o delta_policy do central_api na troca de schema.
func schemaGuardClient(sent *[]manifest.Raw) RawManifestClient {
	return rawClientFunc(func(_ context.Context, env queue.Envelope) (RawManifestResponse, error) {
		raw, err := decodeRawEnvelope(env)
		if err != nil {
			return RawManifestResponse{}, err
		}
		chain := *sent
		*sent = append(*sent, raw)
		response := RawManifestResponse{StatusCode: 201, ManifestSHA256: env.ManifestSHA256}
		if raw.SnapshotMode == manifest.SnapshotModeDelta &&
			raw.SchemaVersion != chain[len(chain)-1].SchemaVersion {
			response.StatusCode, response.ForceFull = 409, true
			response.Reason = "SCHEMA_INCOMPATIBLE"
		}
		return response, nil
	})
}

func (f rawDrainFixture) requireEmptyOutbox(t *testing.T) {
	t.Helper()
	items, err := f.out.Peek(10)
	require.NoError(t, err)
	require.Empty(t, items)
}

func (f rawDrainFixture) upgradedExecutor() *JobExecutor {
	return &JobExecutor{DeltaStore: f.store, RawOutbox: f.out, RawSpoolDirectory: f.spoolDirectory,
		RawUploader: fixtureRawUploader{},
		RawExtract: func(context.Context, Job) ([]delta.Row, error) {
			return []delta.Row{upgradedRow()}, nil
		}}
}

func upgradedJob(id string, token uint64, mode manifest.SnapshotMode) *Job {
	request := cnesRequest("2", mode)
	return &Job{ID: id, TenantID: "tenant", FencingToken: token, UploadURL: "upload",
		Params: extractor.ExtractionParams{Intent: extractor.IntentCnesProfissionais,
			Competencia: "202601"}, RawRequest: &request}
}

func TestEnvelopeGravadoPeloAgenteAnteriorSaiComOsBytesOriginais(t *testing.T) {
	f, payload := newRawV1Fixture(t)
	var sent []manifest.Raw
	var uploaded []byte
	drainer := f.drainer(schemaGuardClient(&sent))
	drainer.Uploader = captureUploader(func(data []byte) { uploaded = data })

	require.NoError(t, drainer.Drain(context.Background(), f.out))

	require.Equal(t, payload, uploaded)
	file, err := pq.OpenFile(bytes.NewReader(uploaded), int64(len(uploaded)))
	require.NoError(t, err)
	require.Len(t, file.Schema().Columns(), 14)
	require.Equal(t, []manifest.Raw{f.raw}, sent)
	require.Equal(t, "1", sent[0].SchemaVersion)
	committed, err := f.store.GetCommitted(f.ref.SourceKey)
	require.NoError(t, err)
	require.Equal(t, rawV1Hashes(t), committed)
	f.requireEmptyOutbox(t)
}

type captureUploader func([]byte)

func (c captureUploader) PutRaw(_ context.Context, request upload.RawPutRequest) (int64, error) {
	data, err := io.ReadAll(request.Body)
	c(data)
	return int64(len(data)), err
}

func TestRetomadaDoJobDoAgenteAnteriorReusaOEnvelopeSemReextrair(t *testing.T) {
	f, _ := newRawV1Fixture(t)
	executor := f.upgradedExecutor()
	executor.RawExtract = func(context.Context, Job) ([]delta.Row, error) {
		t.Fatal("reextraiu job com envelope gravado")
		return nil, nil
	}
	job := upgradedJob(f.ref.JobID, f.ref.FencingToken, manifest.SnapshotModeFull)

	_, err := executor.RunRaw(context.Background(), job)

	require.NoError(t, err)
	items, err := f.out.Peek(10)
	require.NoError(t, err)
	require.Len(t, items, 1)
	require.Equal(t, f.env.ManifestJSON, items[0].Envelope.ManifestJSON)
	require.Equal(t, f.raw.ObjectSHA256, job.Sha256)
}

func TestDeltaSobreBaseDoAgenteAnteriorPedeFullESoOFullReabreACadeia(t *testing.T) {
	f, _ := newRawV1Fixture(t)
	var sent []manifest.Raw
	drainer := f.drainer(schemaGuardClient(&sent))
	ctx := context.Background()
	require.NoError(t, drainer.Drain(ctx, f.out))
	executor := f.upgradedExecutor()

	_, err := executor.RunRaw(ctx, upgradedJob("delta-job", 3, manifest.SnapshotModeDelta))
	require.NoError(t, err)
	require.NoError(t, drainer.Drain(ctx, f.out))

	reason, forced, err := f.store.ForceFull(f.ref.SourceKey)
	require.NoError(t, err)
	require.True(t, forced)
	require.Equal(t, "SCHEMA_INCOMPATIBLE", reason)
	f.requireEmptyOutbox(t)
	_, err = executor.RunRaw(ctx, upgradedJob("delta-2", 4, manifest.SnapshotModeDelta))
	require.ErrorContains(t, err, "force_full=required")

	_, err = executor.RunRaw(ctx, upgradedJob("full-job", 5, manifest.SnapshotModeFull))
	require.NoError(t, err)
	require.NoError(t, drainer.Drain(ctx, f.out))
	_, forced, err = f.store.ForceFull(f.ref.SourceKey)
	require.NoError(t, err)
	require.False(t, forced)

	_, err = executor.RunRaw(ctx, upgradedJob("delta-3", 6, manifest.SnapshotModeDelta))
	require.NoError(t, err)
	require.NoError(t, drainer.Drain(ctx, f.out))
	last := sent[len(sent)-1]
	require.Equal(t, "2", last.SchemaVersion)
	require.Equal(t, uint32(2), last.Sequence)
	require.Zero(t, last.RowCount)
	f.requireEmptyOutbox(t)
}
