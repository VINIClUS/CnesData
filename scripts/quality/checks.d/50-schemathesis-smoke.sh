#!/usr/bin/env bash
# Every central_api OpenAPI operation answers without 5xx and as documented (small fixed sample).
# The aws app runs in process under moto (ASGI); 40-schemathesis in nightly.d widens the sample.
set -euo pipefail
uv run --no-build pytest -q -p no:cacheprovider tests/api_fuzz
