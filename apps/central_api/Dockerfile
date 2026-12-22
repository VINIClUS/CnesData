FROM python:3.13-slim@sha256:608ead88b4be5e5f73e861b3fc7cc07076c9565a907051140a252e4d7be36534 AS builder
RUN apt-get update && \
    apt-get install --no-install-recommends -y cargo gcc rustc && \
    rm -rf /var/lib/apt/lists/*
RUN pip install --no-cache-dir --only-binary :all: uv==0.9.26
WORKDIR /app
COPY pyproject.toml uv.lock ./
COPY packages/cnes_contracts/pyproject.toml packages/cnes_contracts/pyproject.toml
COPY packages/cnes_domain/pyproject.toml packages/cnes_domain/pyproject.toml
COPY packages/cnes_infra/pyproject.toml packages/cnes_infra/pyproject.toml
COPY apps/billing_worker/pyproject.toml apps/billing_worker/pyproject.toml
COPY apps/central_api/pyproject.toml apps/central_api/pyproject.toml
COPY apps/data_processor/pyproject.toml apps/data_processor/pyproject.toml
# --no-config: uv pip would read the root override-dependencies as an unhashed requirement.
RUN uv export --locked --no-dev --no-emit-workspace --package central-api \
        --format requirements-txt --quiet --output-file /tmp/requirements.txt && \
    uv pip install --system --no-config --require-hashes -r /tmp/requirements.txt
COPY packages/ packages/
COPY apps/central_api/ apps/central_api/
RUN uv build --wheel --out-dir /wheels packages/cnes_contracts && \
    uv build --wheel --out-dir /wheels packages/cnes_domain && \
    uv build --wheel --out-dir /wheels packages/cnes_infra && \
    uv build --wheel --out-dir /wheels apps/central_api && \
    uv pip install --system --no-deps /wheels/*.whl

FROM python:3.13-slim@sha256:608ead88b4be5e5f73e861b3fc7cc07076c9565a907051140a252e4d7be36534 AS production
ARG AWS_SIGNING_HELPER_VERSION=1.8.7
ARG AWS_SIGNING_HELPER_SHA256=f11193c03ec71aec6f0f7523b734ba8d439f7c85dc09fa77011ea5e67ae33061
RUN groupadd --system --gid 10001 app && \
    useradd --system --uid 10001 --gid 10001 --no-create-home \
            --home-dir /nonexistent --shell /usr/sbin/nologin app
RUN mkdir -p /opt/aws && \
    release="https://rolesanywhere.amazonaws.com/releases/${AWS_SIGNING_HELPER_VERSION}" && \
    python -c "import sys, urllib.request; urllib.request.urlretrieve(sys.argv[1], sys.argv[2])" \
        "${release}/X86_64/Linux/Amzn2023/aws_signing_helper" /opt/aws/aws_signing_helper && \
    echo "${AWS_SIGNING_HELPER_SHA256}  /opt/aws/aws_signing_helper" \
        | sha256sum --check --strict - && \
    chmod 0555 /opt/aws/aws_signing_helper
COPY --from=builder /usr/local/lib/python3.13/site-packages \
     /usr/local/lib/python3.13/site-packages
COPY --from=builder /usr/local/bin/uvicorn /usr/local/bin/uvicorn
RUN rm -rf /usr/local/lib/python3.13/site-packages/pip \
           /usr/local/lib/python3.13/site-packages/pip-*.dist-info \
           /usr/local/lib/python3.13/site-packages/uv \
           /usr/local/lib/python3.13/site-packages/uv-*.dist-info \
           /usr/local/lib/python3.13/ensurepip
COPY --chmod=0555 apps/central_api/docker/production-entrypoint.sh \
     /usr/local/bin/production-entrypoint
COPY --chmod=0555 apps/central_api/docker/aws_credentials.py \
     /usr/local/bin/cnesdata-aws-credentials
# BuildKit applies COPY --chmod to the parents it creates: 0444 would leave /etc/cnesdata
# untraversable for uid 10001 and botocore would silently find no profile.
RUN install -d -m 0755 /etc/cnesdata
COPY --chmod=0444 apps/central_api/docker/aws-config /etc/cnesdata/aws-config
ARG OS_PATCH_LEVEL=base
RUN echo "os-patch-level=${OS_PATCH_LEVEL}" && \
    apt-get update && \
    apt-get upgrade -y --no-install-recommends && \
    rm -rf /var/lib/apt/lists/*
ENV PROFILE=aws \
    AWS_PRODUCTION_POLICY=true \
    AWS_CONFIG_FILE=/etc/cnesdata/aws-config \
    AWS_SHARED_CREDENTIALS_FILE=/dev/null \
    AWS_EC2_METADATA_DISABLED=true
USER 10001:10001
EXPOSE 8000
HEALTHCHECK --interval=15s --timeout=15s --retries=3 --start-period=60s \
    CMD python -c "import sys, urllib.request; urllib.request.urlopen(sys.argv[1])" \
        http://localhost:8000/api/v1/system/health
ENTRYPOINT ["/usr/local/bin/production-entrypoint"]
