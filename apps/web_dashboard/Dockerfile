# syntax=docker/dockerfile:1.7

# ---------- Stage 1: dependencies and source ----------
FROM oven/bun:1.3-alpine@sha256:5acc90a93e91ff07bf72aa90a7c9f0fa189765aec90b47bdbf2152d2196383c0 AS source
WORKDIR /app

# Install deps first for cache reuse
COPY apps/web_dashboard/package.json apps/web_dashboard/bun.lock ./
RUN bun install --frozen-lockfile

# Copy source + the OpenAPI contract
COPY apps/web_dashboard/ ./
COPY docs/contracts/openapi.json /openapi/openapi.json

# Override the codegen script's path resolution at build time
ENV OPENAPI_PATH=/openapi/openapi.json

# ---------- Stage 2: build for the nginx image ----------
FROM source AS builder

# Build-time frontend config (Vite inlines VITE_* at build). Defaults keep the
# same-origin nginx proxy; deploy workflows pass the per-environment API base.
ARG VITE_API_BASE_URL=/api/v1
ARG VITE_PRECOS_NOINDEX=true
ARG VITE_OIDC_AUTHORITY=""
ARG VITE_OIDC_CLIENT_ID=""
ARG VITE_OIDC_REDIRECT_URI=""
ARG VITE_OIDC_DOMAIN=""
ENV VITE_API_BASE_URL=$VITE_API_BASE_URL
ENV VITE_PRECOS_NOINDEX=$VITE_PRECOS_NOINDEX
ENV VITE_OIDC_AUTHORITY=$VITE_OIDC_AUTHORITY
ENV VITE_OIDC_CLIENT_ID=$VITE_OIDC_CLIENT_ID
ENV VITE_OIDC_REDIRECT_URI=$VITE_OIDC_REDIRECT_URI
ENV VITE_OIDC_DOMAIN=$VITE_OIDC_DOMAIN

RUN bun run codegen && bun run build && bun run bundle:check

# ---------- Production static release (buildctl --opt target=dist) ----------
# Production VITE_* values; unminified because the dist oracle in
# tests/deploy/test_dashboard_dist.py inspects the compiled API client.
# The OIDC values are the public env/prod Cognito outputs issuer, client_id and domain, plus the
# client callback_urls[0]: the build has no AWS credential, and promote.sh dashboard refuses a dist
# whose compiled values diverge from the tofu outputs.
FROM source AS dist-build
ENV VITE_RUNTIME_POLICY=production \
    VITE_API_BASE_URL=https://api.cnesdata.com.br/api/v1 \
    VITE_OIDC_AUTHORITY=https://cognito-idp.us-east-2.amazonaws.com/us-east-2_TSRxPVUrA \
    VITE_OIDC_CLIENT_ID=44cfgc5jihja709uvr88t6hpbb \
    VITE_OIDC_REDIRECT_URI=https://cnesdata.com.br/auth/callback \
    VITE_OIDC_DOMAIN=https://cnesdata-prod54qgag.auth.us-east-2.amazoncognito.com
# Jenkins buildkitd is capped at 1 GiB: tsc -b under bun peaks ~1.2 GiB, so the typecheck stays
# in the PR workflow and the builder stage; the JSC/mimalloc knobs cut vite's peak ~130 MiB.
RUN bun run codegen && BUN_JSC_forceRAMSize=402653184 MIMALLOC_PURGE_DELAY=0 \
    bunx --no-install vite build --minify false

FROM mcr.microsoft.com/playwright:v1.59.1-noble@sha256:b0ab6f3cb99aa7803adbc14d9027ec1785fc6e433b97e134e0f8fe61683b6b53 AS dist-test
COPY --from=ghcr.io/astral-sh/uv:0.9.26@sha256:9a23023be68b2ed09750ae636228e903a54a05ea56ed03a934d00fe9fbeded4b /uv /usr/local/bin/uv
ENV CI=true \
    UV_LINK_MODE=copy \
    UV_PYTHON_INSTALL_DIR=/opt/uv-python \
    UV_PROJECT_ENVIRONMENT=/opt/venv
WORKDIR /work
COPY pyproject.toml uv.lock pytest.ini conftest.py ./
COPY packages/cnes_contracts/pyproject.toml packages/cnes_contracts/
COPY packages/cnes_domain/pyproject.toml packages/cnes_domain/
COPY packages/cnes_infra/pyproject.toml packages/cnes_infra/
COPY apps/central_api/pyproject.toml apps/central_api/
COPY apps/billing_worker/pyproject.toml apps/billing_worker/
COPY apps/data_processor/pyproject.toml apps/data_processor/
RUN uv sync --locked --no-install-workspace --package cnesdata-workspace \
        --package cnes-domain --managed-python --python 3.13
COPY packages/cnes_domain/ packages/cnes_domain/
RUN uv sync --locked --package cnesdata-workspace --package cnes-domain \
        --managed-python --python 3.13
COPY deploy/ deploy/
COPY tests/deploy/ tests/deploy/
COPY infra/opentofu/modules/cognito/main.tf infra/opentofu/modules/cognito/main.tf
COPY infra/opentofu/env/prod/main.tf infra/opentofu/env/prod/main.tf
COPY --from=source /app/node_modules apps/web_dashboard/node_modules
COPY --from=dist-build /app/dist /dist
RUN PRODUCTION_DIST=/dist uv run --no-sync pytest -q -p no:cacheprovider \
        tests/deploy/test_dashboard_dist.py -k test_dist_

FROM scratch AS dist
COPY --from=dist-test /dist/ /

# ---------- Final stage: nginx (default target, keep last) ----------
FROM nginx:1.29-alpine@sha256:5616878291a2eed594aee8db4dade5878cf7edcb475e59193904b198d9b830de
# OS_PATCH_LEVEL is referenced in the RUN so its value is part of the layer
# cache key: without it the upgrade freezes at first-build package versions.
ARG OS_PATCH_LEVEL=base
RUN echo "os-patch-level=${OS_PATCH_LEVEL}" && \
    apk upgrade --no-cache && apk add --no-cache gettext
COPY --from=builder /app/dist /usr/share/nginx/html
COPY apps/web_dashboard/nginx/default.conf.template /etc/nginx/templates/default.conf.template
COPY apps/web_dashboard/nginx/security-headers.conf /etc/nginx/templates/security-headers.conf
COPY apps/web_dashboard/nginx/entrypoint.sh /docker-entrypoint.d/40-render-config.sh
RUN chmod +x /docker-entrypoint.d/40-render-config.sh
EXPOSE 80
# 127.0.0.1, not localhost: BusyBox wget only tries the first getaddrinfo result
# (::1 here), unlike central_api's urllib.request which falls back to IPv4.
HEALTHCHECK --interval=30s --timeout=3s CMD wget --quiet --spider http://127.0.0.1/healthz || exit 1
