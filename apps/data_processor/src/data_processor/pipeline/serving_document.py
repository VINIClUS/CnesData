"""Serialização canônica do documento de serving, comum às fontes."""

import json

from cnes_contracts.manifests.outputs import ServingDocument


def render_serving_document(document: ServingDocument) -> bytes:
    envelope = {
        "schema_version": document.schema_version,
        "tenant_id": document.tenant_id,
        "run_id": document.run_id,
        "generated_at": document.generated_at.isoformat().replace("+00:00", "Z"),
    }
    body = {**envelope, **document.payload}
    return (json.dumps(body, indent=2, ensure_ascii=False) + "\n").encode("utf-8")
