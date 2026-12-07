package worker_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

	_ "github.com/nakagami/firebirdsql"

	"github.com/cnesdata/dumpagent/internal/extractor"
	"github.com/cnesdata/dumpagent/internal/upload"
	"github.com/cnesdata/dumpagent/internal/worker"
)

type registerStub struct {
	calls   int32
	lastID  string
	lastMan []worker.ManifestEntry
	err     error
}

func (r *registerStub) fn() worker.RegisterFunc {
	return func(_ context.Context, jobID string, files []worker.ManifestEntry) error {
		atomic.AddInt32(&r.calls, 1)
		r.lastID = jobID
		r.lastMan = append([]worker.ManifestEntry(nil), files...)
		return r.err
	}
}

func TestRunSIAPipeline_UploadsNFilesAndRegistersOnce(t *testing.T) {
	var uploadCalls int32
	upServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		atomic.AddInt32(&uploadCalls, 1)
		w.WriteHeader(http.StatusOK)
	}))
	defer upServer.Close()

	reg := &registerStub{}
	job := worker.ClaimedJob{
		JobID:       "11111111-1111-1111-1111-111111111111",
		SourceType:  "SIA_LOCAL",
		Competencia: "202601",
		Files: []worker.FileManifestRef{
			{FatoSubtype: "SIA_APA", ObjectKey: "sia/2026-01/apa.parquet.gz", PresignedURL: upServer.URL + "/apa"},
			{FatoSubtype: "SIA_BPI", ObjectKey: "sia/2026-01/bpi.parquet.gz", PresignedURL: upServer.URL + "/bpi"},
			{FatoSubtype: "DIM_MUNICIPIO", ObjectKey: "sia/2026-01/cadmun.parquet.gz", PresignedURL: upServer.URL + "/cad"},
			{
				FatoSubtype: "DIM_SIGTAP", ObjectKey: "sia/2026-01/sigtap.parquet.gz",
				PresignedURL: upServer.URL + "/sig",
			},
		},
	}
	cfg := worker.SIAPipelineConfig{
		SIADir:   siaFixturesDir(),
		Uploader: upload.NewHTTP(nil),
		Register: reg.fn(),
	}
	err := worker.RunSIAPipeline(context.Background(), cfg, job)
	require.NoError(t, err)
	require.Equal(t, int32(4), atomic.LoadInt32(&uploadCalls))
	require.Equal(t, int32(1), atomic.LoadInt32(&reg.calls))
	require.Len(t, reg.lastMan, 4)
	require.Equal(t, "SIA_APA", reg.lastMan[0].FatoSubtype)
	require.Greater(t, reg.lastMan[0].SizeBytes, int64(0))
	require.Len(t, reg.lastMan[0].Sha256, 64)
}

func TestRunSIAPipeline_PropagatesUploadError(t *testing.T) {
	upServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer upServer.Close()

	reg := &registerStub{}
	cfg := worker.SIAPipelineConfig{
		SIADir:   siaFixturesDir(),
		Uploader: upload.NewHTTP(nil),
		Register: reg.fn(),
	}
	job := worker.ClaimedJob{
		JobID:      "11111111-1111-1111-1111-111111111111",
		SourceType: "SIA_LOCAL",
		Files: []worker.FileManifestRef{
			{FatoSubtype: "SIA_APA", ObjectKey: "x.parquet.gz", PresignedURL: upServer.URL + "/x"},
		},
	}
	err := worker.RunSIAPipeline(context.Background(), cfg, job)
	require.Error(t, err)
	require.Equal(t, int32(0), atomic.LoadInt32(&reg.calls))
}

func TestRunSIAPipeline_UnknownSubtype(t *testing.T) {
	reg := &registerStub{}
	cfg := worker.SIAPipelineConfig{
		SIADir:   siaFixturesDir(),
		Uploader: upload.NewHTTP(nil),
		Register: reg.fn(),
	}
	job := worker.ClaimedJob{
		JobID: "11111111-1111-1111-1111-111111111111",
		Files: []worker.FileManifestRef{
			{FatoSubtype: "BOGUS", ObjectKey: "x.parquet.gz", PresignedURL: "http://localhost/x"},
		},
	}
	err := worker.RunSIAPipeline(context.Background(), cfg, job)
	require.Error(t, err)
}

func TestRunSIAPipeline_ExtractErrorNaoFazUpload(t *testing.T) {
	reg := &registerStub{}
	cfg := worker.SIAPipelineConfig{
		SIADir:   siaFixturesDir(),
		Uploader: upload.NewHTTP(nil),
		Register: reg.fn(),
	}
	job := worker.ClaimedJob{
		JobID:       "11111111-1111-1111-1111-111111111111",
		SourceType:  "SIA_LOCAL",
		Competencia: "209912",
		Files: []worker.FileManifestRef{
			{FatoSubtype: "DIM_SIGTAP", ObjectKey: "x.parquet.gz", PresignedURL: "http://127.0.0.1:1/x"},
		},
	}
	err := worker.RunSIAPipeline(context.Background(), cfg, job)
	require.ErrorContains(t, err, "sia_sigtap_empty")
	require.Equal(t, int32(0), atomic.LoadInt32(&reg.calls))
}

func TestRunSIAPipeline_NilRegister(t *testing.T) {
	upServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer upServer.Close()
	cfg := worker.SIAPipelineConfig{
		SIADir:   siaFixturesDir(),
		Uploader: upload.NewHTTP(nil),
		Register: nil,
	}
	job := worker.ClaimedJob{
		JobID:      "11111111-1111-1111-1111-111111111111",
		SourceType: "SIA_LOCAL",
		Files: []worker.FileManifestRef{
			{FatoSubtype: "SIA_APA", ObjectKey: "x.parquet.gz", PresignedURL: upServer.URL + "/x"},
		},
	}
	err := worker.RunSIAPipeline(context.Background(), cfg, job)
	require.Error(t, err)
}

func TestRunSIAPipeline_RegisterError(t *testing.T) {
	upServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer upServer.Close()

	reg := &registerStub{err: errors.New("http_500")}
	cfg := worker.SIAPipelineConfig{
		SIADir:   siaFixturesDir(),
		Uploader: upload.NewHTTP(nil),
		Register: reg.fn(),
	}
	job := worker.ClaimedJob{
		JobID:      "11111111-1111-1111-1111-111111111111",
		SourceType: "SIA_LOCAL",
		Files: []worker.FileManifestRef{
			{FatoSubtype: "SIA_APA", ObjectKey: "x.parquet.gz", PresignedURL: upServer.URL + "/x"},
		},
	}
	err := worker.RunSIAPipeline(context.Background(), cfg, job)
	require.Error(t, err)
}

func TestDispatch_UnknownSourceType(t *testing.T) {
	err := worker.Dispatch(context.Background(), worker.ClaimedJob{SourceType: "UNKNOWN"}, worker.DispatchConfig{})
	require.Error(t, err)
}

func TestDispatch_SIALocalRoutes(t *testing.T) {
	upServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer upServer.Close()

	reg := &registerStub{}
	cfg := worker.DispatchConfig{
		SIA: worker.SIAPipelineConfig{
			SIADir:   siaFixturesDir(),
			Uploader: upload.NewHTTP(nil),
			Register: reg.fn(),
		},
	}
	job := worker.ClaimedJob{
		JobID:      "11111111-1111-1111-1111-111111111111",
		SourceType: "SIA_LOCAL",
		Files: []worker.FileManifestRef{
			{FatoSubtype: "SIA_APA", ObjectKey: "x.parquet.gz", PresignedURL: upServer.URL + "/x"},
		},
	}
	require.NoError(t, worker.Dispatch(context.Background(), job, cfg))
	require.Equal(t, int32(1), atomic.LoadInt32(&reg.calls))
}

func TestDispatch_BPARoutesWithoutFBReturnsExtractError(t *testing.T) {
	// FB connection fail → extractor error propagates; confirms dispatch wires to RunBPAPipeline.
	cfg := worker.DispatchConfig{
		BPA: worker.BPAPipelineConfig{
			GDBPath: "C:/nonexistent/bpamag.gdb",
			FBHost:  "127.0.0.1", FBPort: 59999,
			FBUser: "SYSDBA", FBPassword: "x",
		},
	}
	job := worker.ClaimedJob{
		JobID:       "11111111-1111-1111-1111-111111111111",
		SourceType:  "BPA_MAG",
		Competencia: "202601",
		Files: []worker.FileManifestRef{
			{FatoSubtype: "BPA_C", ObjectKey: "x.parquet.gz", PresignedURL: "http://127.0.0.1:1/x"},
		},
	}
	err := worker.Dispatch(context.Background(), job, cfg)
	require.Error(t, err)
}

func siaFixturesDir() string {
	return filepath.Join("..", "..", "test", "integration", "fixtures", "sia_synthetic")
}

func TestSerializeBPA_UnknownSubtype(t *testing.T) {
	_, err := worker.SerializeBPA("BOGUS_BPA", &extractor.BPAResult{})
	require.Error(t, err)
	require.Contains(t, err.Error(), "unknown_bpa_subtype=BOGUS_BPA")
}

func TestSerializeSIA_UnknownSubtype(t *testing.T) {
	_, err := worker.SerializeSIA("BOGUS_SIA", &extractor.SIAResult{})
	require.Error(t, err)
	require.Contains(t, err.Error(), "unknown_sia_subtype=BOGUS_SIA")
}

func TestRunBPAPipeline_FBUnreachablePropagates(t *testing.T) {
	// FB host is unroutable + port is high-unused → sql.Open is lazy,
	// QueryContext in extractBPAC fails with dial error; error must
	// propagate up through RunBPAPipeline wrapped as bpa_extract.
	cfg := worker.BPAPipelineConfig{
		GDBPath:    "C:/nonexistent/bpamag.gdb",
		FBHost:     "127.0.0.1",
		FBPort:     59999,
		FBUser:     "SYSDBA",
		FBPassword: "x",
		Register: func(_ context.Context, _ string,
			_ []worker.ManifestEntry) error {
			t.Fatal("register should NOT be called on extract failure")
			return nil
		},
	}
	job := worker.ClaimedJob{
		JobID:       "11111111-1111-1111-1111-111111111111",
		SourceType:  "BPA_MAG",
		Competencia: "202601",
		Files: []worker.FileManifestRef{
			{FatoSubtype: "BPA_C", ObjectKey: "x.parquet.gz",
				PresignedURL: "http://127.0.0.1:1/x"},
		},
	}
	err := worker.RunBPAPipeline(context.Background(), cfg, job)
	require.Error(t, err)
	require.Contains(t, err.Error(), "bpa_extract")
}
