package worker_test

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/cnesdata/dumpagent/internal/audit"
	"github.com/cnesdata/dumpagent/internal/manifest"
	"github.com/cnesdata/dumpagent/internal/rawclient"
	"github.com/cnesdata/dumpagent/internal/upload"
	"github.com/cnesdata/dumpagent/internal/worker"
)

func TestFontesForaDoCnesGravamTrilhaCompletaPorSubtipo(t *testing.T) {
	cases := map[manifest.SourceType]func(t *testing.T) worker.RawSourcesConfig{
		manifest.SourceTypeSIHD: func(t *testing.T) worker.RawSourcesConfig {
			return worker.RawSourcesConfig{SIHD: sihdRawDB(t)}
		},
		manifest.SourceTypeBPAMag: func(t *testing.T) worker.RawSourcesConfig {
			return worker.RawSourcesConfig{BPA: bpaRawDB(t)}
		},
		manifest.SourceTypeSIALocal: func(t *testing.T) worker.RawSourcesConfig {
			return worker.RawSourcesConfig{SIADir: siaRawDir(t)}
		},
	}
	key := []byte("0123456789abcdef0123456789abcdef")
	for source, config := range cases {
		t.Run(string(source), func(t *testing.T) {
			_, server := newEdgeStub(t)
			exe := newRawExecutor(t)
			exe.RawUploader = upload.NewHTTP(server.Client())
			exe.RawPayload = worker.NewRawPayloadExtractor(config(t))
			dir := t.TempDir()
			exe.AuditLogger = audit.New(dir, "machine", "tenant", key)
			drainer := worker.NewRawDrainer(rawclient.New(server.URL, nil), exe.DeltaStore)
			drainer.SpoolDirectory = exe.RawSpoolDirectory
			drainer.Uploader, drainer.AuditLogger = exe.RawUploader, exe.AuditLogger

			_, err := exe.RunRawSource(context.Background(), rawSourceJobs(source, server.URL))
			require.NoError(t, err)
			require.NoError(t, drainer.Drain(context.Background(), exe.RawOutbox))

			files, err := filepath.Glob(filepath.Join(dir, "events-*.jsonl"))
			require.NoError(t, err)
			require.Len(t, files, 1)
			valid, invalid, err := audit.VerifyFile(files[0], key)
			require.NoError(t, err)
			require.Empty(t, invalid)
			require.Len(t, valid, 3*len(rawSourcePairs[source]))
			for _, event := range valid {
				require.Equal(t, rawPairKey(source, "").Source, event["source"])
			}
		})
	}
}
