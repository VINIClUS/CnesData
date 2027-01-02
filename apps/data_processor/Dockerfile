FROM python:3.13-slim@sha256:608ead88b4be5e5f73e861b3fc7cc07076c9565a907051140a252e4d7be36534 AS builder
RUN pip install --no-cache-dir --only-binary :all: uv==0.9.26
WORKDIR /app
ENV UV_COMPILE_BYTECODE=1
COPY pyproject.toml uv.lock ./
COPY packages/cnes_contracts/pyproject.toml packages/cnes_contracts/pyproject.toml
COPY packages/cnes_domain/pyproject.toml packages/cnes_domain/pyproject.toml
COPY packages/cnes_infra/pyproject.toml packages/cnes_infra/pyproject.toml
COPY apps/billing_worker/pyproject.toml apps/billing_worker/pyproject.toml
COPY apps/central_api/pyproject.toml apps/central_api/pyproject.toml
COPY apps/data_processor/pyproject.toml apps/data_processor/pyproject.toml
# --no-config: uv pip would read the root override-dependencies as an unhashed requirement.
RUN uv export --locked --no-dev --no-emit-workspace --package data-processor \
        --format requirements-txt --quiet --output-file /tmp/requirements.txt && \
    uv pip install --system --no-config --require-hashes -r /tmp/requirements.txt
COPY packages/ packages/
COPY apps/data_processor/ apps/data_processor/
RUN uv build --wheel --out-dir /wheels packages/cnes_contracts && \
    uv build --wheel --out-dir /wheels packages/cnes_domain && \
    uv build --wheel --out-dir /wheels packages/cnes_infra && \
    uv build --wheel --out-dir /wheels apps/data_processor && \
    uv pip install --system --no-deps /wheels/*.whl

FROM python:3.13-slim@sha256:608ead88b4be5e5f73e861b3fc7cc07076c9565a907051140a252e4d7be36534
RUN groupadd -r app && useradd -r -g app app
RUN mkdir -p /logs /data && chown -R app:app /logs /data
COPY --from=builder /usr/local/lib/python3.13/site-packages \
     /usr/local/lib/python3.13/site-packages
RUN rm -rf /usr/local/lib/python3.13/site-packages/pip \
           /usr/local/lib/python3.13/site-packages/pip-*.dist-info \
           /usr/local/lib/python3.13/site-packages/uv \
           /usr/local/lib/python3.13/site-packages/uv-*.dist-info \
           /usr/local/lib/python3.13/ensurepip
# OS_PATCH_LEVEL is referenced in the RUN so its value is part of the layer
# cache key: without it the upgrade freezes at first-build package versions.
ARG OS_PATCH_LEVEL=base
RUN echo "os-patch-level=${OS_PATCH_LEVEL}" && \
    apt-get update && \
    apt-get upgrade -y --no-install-recommends && \
    rm -rf /var/lib/apt/lists/*
# Polars keeps freed pages resident by default; returning them lets large units fit the task memory.
ENV _RJEM_MALLOC_CONF=dirty_decay_ms:100,muzzy_decay_ms:0
# Fargate bind mounts are root:root 0755 unless the image declares VOLUME at the path.
VOLUME ["/tmp", "/logs", "/data"]
USER app
ENTRYPOINT ["python", "-m", "data_processor.main"]
