#!/usr/bin/env bash
# Steps of the build job (Jenkinsfile). Registry auth lives in $DOCKER_CONFIG for the build.
set -euo pipefail

OUT="${OUT:-out}"
SOURCE_LABEL="org.opencontainers.image.source=https://github.com/VINIClUS/CnesData"

fail() {
  printf '%s\n' "$*" >&2
  exit 1
}

require_env() {
  local name
  for name in "$@"; do
    [ -n "${!name:-}" ] || fail "env_missing name=${name}"
  done
}

py() {
  if [ -n "${DEPLOY_PYTHON:-}" ]; then
    "$DEPLOY_PYTHON" "$@"
  else
    uv run --no-project --python 3.13 python "$@"
  fi
}

# Prints absent or present; any registry answer other than a clear 404 fails closed.
registry_state() {
  local ref="$1" output status
  set +e
  output="$(crane digest "$ref" 2>&1)"
  status=$?
  set -e
  if [ "$status" -eq 0 ]; then
    echo present
  elif grep -qE 'MANIFEST_UNKNOWN|NAME_UNKNOWN|status code 404' <<<"$output"; then
    echo absent
  else
    printf 'registry_error ref=%s status=%s\n%s\n' "$ref" "$status" "$output" >&2
    return 1
  fi
}

buildctl_dockerfile() {
  local directory="$1"
  shift
  buildctl build --frontend dockerfile.v0 --local context=. --local "dockerfile=${directory}" \
    --opt filename=Dockerfile --opt platform=linux/amd64 "$@"
}

cmd_login() {
  require_env GHCR_USER GHCR_TOKEN DOCKER_CONFIG
  mkdir -p "$DOCKER_CONFIG"
  printf '%s' "$GHCR_TOKEN" | crane auth login ghcr.io -u "$GHCR_USER" --password-stdin
}

cmd_state() {
  require_env CNESDATA_GHCR TREE
  registry_state "${CNESDATA_GHCR}/release:tree-${TREE}"
}

cmd_image() {
  local app="$1" target="${2:-}" digest patch
  require_env CNESDATA_GHCR TREE
  patch="${OS_PATCH_LEVEL:-$(date -u +%Y-%m-%d)-jenkins-${BUILD_NUMBER:-0}}"
  local -a extra=()
  [ -z "$target" ] || extra=(--opt "target=${target}")
  mkdir -p "$OUT"
  buildctl_dockerfile "apps/${app}" "${extra[@]}" \
    --opt "build-arg:OS_PATCH_LEVEL=${patch}" --opt "label:${SOURCE_LABEL}" \
    --opt attest:sbom= --opt attest:provenance=mode=max \
    --output "type=image,name=${CNESDATA_GHCR}/${app}:tree-${TREE},push=true,oci-mediatypes=true" \
    --metadata-file "${OUT}/${app}.metadata.json"
  digest="$(jq -er '."containerimage.digest"' "${OUT}/${app}.metadata.json")"
  [[ "$digest" =~ ^sha256:[0-9a-f]{64}$ ]] || fail "image_digest=invalid app=${app}"
  printf '%s/%s@%s\n' "$CNESDATA_GHCR" "$app" "$digest" > "${OUT}/${app}.ref"
  printf 'image=pushed app=%s ref=%s\n' "$app" "$(cat "${OUT}/${app}.ref")"
}

cmd_dist() {
  local digest
  require_env CNESDATA_GHCR TREE
  rm -rf "${OUT}/dist"
  mkdir -p "${OUT}/dist"
  # The 1 GiB buildkitd can't hold vite and the dist-test playwright pull at once, and
  # max-parallelism doesn't serialize pulls: build dist-build into the cache first, unexported.
  buildctl_dockerfile apps/web_dashboard --opt target=dist-build
  buildctl_dockerfile apps/web_dashboard --opt target=dist --output "type=local,dest=${OUT}/dist"
  tar --sort=name --owner=0 --group=0 --numeric-owner --mtime=@0 \
    -cf "${OUT}/dist.tar" -C "${OUT}/dist" .
  (
    cd "$OUT"
    oras push "${CNESDATA_GHCR}/dashboard-dist:tree-${TREE}" \
      --artifact-type application/vnd.cnesdata.dashboard-dist.v1 \
      --annotation "$SOURCE_LABEL" --export-manifest dist.manifest.json \
      dist.tar:application/vnd.cnesdata.dashboard-dist.v1.tar
  )
  digest="sha256:$(sha256sum "${OUT}/dist.manifest.json" | cut -d ' ' -f 1)"
  printf '%s/dashboard-dist@%s\n' "$CNESDATA_GHCR" "$digest" > "${OUT}/dashboard_dist.ref"
  printf 'dist=pushed ref=%s\n' "$(cat "${OUT}/dashboard_dist.ref")"
}

cmd_scan() {
  local ref="$1"
  [[ "$ref" =~ @sha256:[0-9a-f]{64}$ ]] || fail "scan_ref=invalid ref=${ref}"
  trivy image --scanners vuln --severity CRITICAL,HIGH --ignore-unfixed --exit-code 1 \
    --ignorefile .trivyignore --platform linux/amd64 "$ref"
}

cmd_release() {
  require_env CNESDATA_GHCR TREE COMMIT
  [ "$(registry_state "${CNESDATA_GHCR}/release:tree-${TREE}")" = absent ] \
    || fail "release=already_present tree=${TREE}"
  mkdir -p "${OUT}/release"
  py -m deploy.release record --tree "$TREE" --commit "$COMMIT" \
    --central-api "$(cat "${OUT}/central_api.ref")" \
    --data-processor "$(cat "${OUT}/data_processor.ref")" \
    --dashboard-dist "$(cat "${OUT}/dashboard_dist.ref")" \
    --compose deploy/api/compose.yaml \
    --out "${OUT}/release/release.json" --compose-out "${OUT}/release/compose.yaml"
  (
    cd "${OUT}/release"
    oras push "${CNESDATA_GHCR}/release:tree-${TREE}" \
      --artifact-type application/vnd.cnesdata.release.v1 --annotation "$SOURCE_LABEL" \
      release.json:application/vnd.cnesdata.release.v1+json compose.yaml:application/yaml
  )
  printf 'release=pushed ref=%s/release:tree-%s\n' "$CNESDATA_GHCR" "$TREE"
}

case "${1:-}" in
  login | state | image | dist | scan | release) "cmd_$1" "${@:2}" ;;
  *) fail "usage: build.sh login|state|image <app> [target]|dist|scan <ref>|release" ;;
esac
