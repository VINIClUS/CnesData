package queue

import (
	"encoding/json"
	"reflect"
	"testing"
)

func TestEnvelopeRawPreservaIdentidadeEBytes(t *testing.T) {
	in := rawEnvelope(t, "job-1", 7)
	payload, err := json.Marshal(in)
	if err != nil {
		t.Fatal(err)
	}
	var fields map[string]any
	if err := json.Unmarshal(payload, &fields); err != nil {
		t.Fatal(err)
	}
	for _, field := range []string{
		"job_id", "fencing_token", "source_key", "manifest_json", "manifest_sha256",
	} {
		if _, ok := fields[field]; !ok {
			t.Errorf("missing_field=%s", field)
		}
	}
	var out Envelope
	if err := json.Unmarshal(payload, &out); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(in, out) {
		t.Fatal("identity_changed=true")
	}
}

const legacyComplete EnvelopeType = "complete"

func TestEnvelopeLegadoPersistidoComMinioKeyAindaDecodifica(t *testing.T) {
	payload := []byte(`{"type":"complete","job_uuid":"legado","size_bytes":4096,` +
		`"sha256":"deadbeef","minio_key":"fato_subtype/t/CNES_VINCULO/202601/x.parquet.gz",` +
		`"fato_subtype":"CNES_VINCULO","enqueued_at":"2026-05-02T10:00:00Z","attempts":3}`)
	var out Envelope
	if err := json.Unmarshal(payload, &out); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if out.Type != legacyComplete || out.JobUUID != "legado" || out.Type == TypeRawManifest {
		t.Fatalf("legacy envelope identity lost: %+v", out)
	}
}
