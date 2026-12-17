#!/usr/bin/env bash
# Steps of the promote job (Jenkinsfile.promote). Never enable xtrace: aws-ra-env exports
# temporary credentials into this shell.
set -euo pipefail
# The saved plan, its JSON and the tofu outputs carry account ids and network ids.
umask 077

OUT="${OUT:-out}"
TOFU_DIR="${TOFU_DIR:-infra/opentofu/env/prod}"
API_BASE="${API_BASE:-https://api.cnesdata.com.br}"
DEPLOY_USER="deploy-cnesdata"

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

TFVARS_COPY=""
AWS_RA_CONFIG=""

cleanup() {
  [ -z "$TFVARS_COPY" ] || rm -f -- "$TFVARS_COPY"
  [ -z "$AWS_RA_CONFIG" ] || rm -f -- "$AWS_RA_CONFIG"
}

py() {
  if [ -n "${DEPLOY_PYTHON:-}" ]; then
    "$DEPLOY_PYTHON" "$@"
  else
    uv run --locked --no-dev --package cnes-infra python "$@"
  fi
}

# ECR hosts, ECR errors and ARNs carry the AWS account id, which must stay out of the job
# console. Unbuffered, so a step killed by its timeout keeps the lines already printed.
redact_account() {
  sed -u -E -e 's/[0-9]{12}(\.dkr\.ecr\.)/<aws_account>\1/g' \
    -e "s/(registry with id ')[0-9]{12}'/\\1<aws_account>'/g" \
    -e 's/(arn:aws[a-z-]*:[a-z0-9-]*:[a-z0-9-]*:)[0-9]{12}:/\1<aws_account>:/g'
}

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

# The GHCR packages are private and HOME is recreated per step, so every step that reads or
# writes them logs in itself; crane, oras and cosign read the same $DOCKER_CONFIG/config.json.
ghcr_login() {
  require_env GHCR_USER GHCR_TOKEN DOCKER_CONFIG
  mkdir -p "$DOCKER_CONFIG"
  printf '%s' "$GHCR_TOKEN" | crane auth login ghcr.io -u "$GHCR_USER" --password-stdin
}

tree() { cat "${OUT}/tree"; }

field() {
  py -m deploy.release field --record "${OUT}/release/release.json" --tree "$(tree)" --name "$1"
}

# aws-ra-env prints export lines and leaves its credential_process config file behind.
aws_env() {
  local exports
  require_env AWS_RA_CERT_FILE AWS_RA_KEY_FILE CNESDATA_AWS_REGION
  exports="$(aws-ra-env)" || fail "aws_ra_env=failed status=$?"
  eval "$exports"
  if [[ "${AWS_CONFIG_FILE:-}" == */aws-ra-config.* ]]; then
    AWS_RA_CONFIG="$AWS_CONFIG_FILE"
  fi
  export AWS_REGION="$CNESDATA_AWS_REGION" AWS_DEFAULT_REGION="$CNESDATA_AWS_REGION"
}

# archive_file zips cutoff_handler.py with its mode on disk, so source_code_hash follows the
# checkout umask; the live state was built from the git modes (0644 and 0755).
normalize_tofu_modes() {
  local entry mode path
  git ls-files -s -z --error-unmatch -- infra/opentofu | while IFS= read -r -d '' entry; do
    mode="${entry%% *}"
    path="${entry#*$'\t'}"
    case "$mode" in
      100644) chmod 0644 -- "$path" || exit 1 ;;
      100755) chmod 0755 -- "$path" || exit 1 ;;
      *) fail "tofu_mode=unsupported mode=${mode} path=${path}" ;;
    esac
  done || fail "tofu_modes=failed"
}

tofu_init() {
  require_env CNESDATA_TOFU_BACKEND_BUCKET CNESDATA_AWS_REGION
  normalize_tofu_modes
  tofu -chdir="$TOFU_DIR" init -input=false -lockfile=readonly \
    -backend-config="bucket=${CNESDATA_TOFU_BACKEND_BUCKET}" \
    -backend-config="region=${CNESDATA_AWS_REGION}" >/dev/null
}

output_raw() { tofu -chdir="$TOFU_DIR" output -raw "$1"; }

plan_file() { realpath -m "${OUT}/tfplan"; }

ssh_deploy() {
  require_env CNESDATA_DEPLOY_SSH_HOST CNESDATA_DEPLOY_SSH_PORT DEPLOY_KNOWN_HOSTS SSH_AUTH_SOCK
  ssh -p "$CNESDATA_DEPLOY_SSH_PORT" -o BatchMode=yes -o StrictHostKeyChecking=yes \
    -o "UserKnownHostsFile=${DEPLOY_KNOWN_HOSTS}" "${DEPLOY_USER}@${CNESDATA_DEPLOY_SSH_HOST}" "$@"
}

release_summary() {
  local name ref
  printf 'release: %s\n' "$(cat "${OUT}/release.ref")"
  for name in central_api data_processor dashboard_dist; do
    ref="$(field "images.${name}")"
    printf '%s: %s\n' "$name" "$ref"
  done
}

# release:tree-<tree> is a mutable tag: it is read once here and every later step uses the digest.
cmd_resolve() {
  local tree tag digest
  require_env CNESDATA_GHCR
  ghcr_login
  if [[ "${RELEASE_TREE:-}" == prod/* ]]; then
    git fetch --no-tags origin "+refs/tags/${RELEASE_TREE}:refs/tags/${RELEASE_TREE}"
  fi
  tree="$(py -m deploy.release resolve-tree --value "${RELEASE_TREE:-}")"
  rm -rf "$OUT"
  mkdir -p "${OUT}/release"
  printf '%s\n' "$tree" > "${OUT}/tree"
  git rev-parse HEAD > "${OUT}/commit"
  tag="${CNESDATA_GHCR}/release:tree-${tree}"
  digest="$(crane digest "$tag")" || fail "release=unresolved ref=${tag}"
  [[ "$digest" =~ ^sha256:[0-9a-f]{64}$ ]] || fail "release=invalid_digest ref=${tag}"
  printf '%s/release@%s\n' "$CNESDATA_GHCR" "$digest" > "${OUT}/release.ref"
  oras pull "$(cat "${OUT}/release.ref")" -o "${OUT}/release"
  field images.data_processor > "${OUT}/processor.ref"
  release_summary > "${OUT}/release-summary.txt"
  printf 'release=resolved tree=%s commit=%s\n' "$tree" "$(cat "${OUT}/commit")"
  cat "${OUT}/release-summary.txt"
}

remove_tfvars_copy() {
  [ -z "$TFVARS_COPY" ] || rm -f -- "$TFVARS_COPY"
}

# The credential file is bound as file<random>.tmp; tofu reads a var-file as JSON only by suffix.
tfvars_copy() {
  require_env PROD_TFVARS WORKSPACE_TMP
  [ -f "$PROD_TFVARS" ] || fail "prod_tfvars=missing"
  TFVARS_COPY="${WORKSPACE_TMP}/prod.tfvars.json"
  rm -f -- "$TFVARS_COPY"
  (umask 077 && cp -- "$PROD_TFVARS" "$TFVARS_COPY")
}

cmd_plan() {
  local digest
  tfvars_copy
  aws_env
  tofu_init
  digest="$(cut -d @ -f 2 "${OUT}/processor.ref")"
  [[ "$digest" =~ ^sha256:[0-9a-f]{64}$ ]] || fail "image_digest=invalid"
  tofu -chdir="$TOFU_DIR" plan -input=false -no-color -lock-timeout=5m \
    -var-file="$TFVARS_COPY" -var "image_digest=${digest}" -out="$(plan_file)" >/dev/null
  remove_tfvars_copy
  tofu -chdir="$TOFU_DIR" show -json "$(plan_file)" > "${OUT}/plan.json"
  py -m deploy.plan_guard "${OUT}/plan.json" | tee "${OUT}/plan-summary.txt"
}

cmd_ecr() {
  local source digest repository target state
  ghcr_login
  aws_env
  tofu_init
  source="$(cat "${OUT}/processor.ref")"
  digest="${source#*@}"
  repository="$(output_raw processor_repository_uri)"
  target="${repository}:tree-$(tree)"
  aws ecr get-login-password | crane auth login "${repository%%/*}" -u AWS --password-stdin
  state="$(registry_state "$target")"
  if [ "$state" = absent ]; then
    crane copy "$source" "$target"
  fi
  [ "$(crane digest "$target")" = "$digest" ] \
    || fail "ecr=digest_mismatch target=${target#*/}"
  printf '%s@%s\n' "$repository" "$digest" > "${OUT}/ecr.ref"
  printf 'ecr=ready ref=%s@%s state=%s\n' "${repository#*/}" "$digest" "$state"
}

cmd_apply() {
  aws_env
  tofu_init
  tofu -chdir="$TOFU_DIR" apply -input=false -no-color -lock-timeout=5m "$(plan_file)" \
    | { grep -E '^Apply complete!' || true; }
}

cmd_dashboard() {
  ghcr_login
  aws_env
  tofu_init
  rm -rf "${OUT}/dist-artifact"
  oras pull "$(field images.dashboard_dist)" -o "${OUT}/dist-artifact"
  # The dist inlines the Cognito values at build time: a recreated pool or client must stop here.
  py -m deploy.dashboard.oidc --dist-tar "${OUT}/dist-artifact/dist.tar" \
    --issuer "$(output_raw cognito_issuer)" --client-id "$(output_raw cognito_client_id)" \
    --domain "$(output_raw cognito_domain)"
  py -m deploy.dashboard.publish --dist-tar "${OUT}/dist-artifact/dist.tar" \
    --bucket "$(output_raw dashboard_bucket_name)" \
    --distribution-id "$(output_raw cloudfront_distribution_id)" \
    --previous "${OUT}/dashboard-previous.json"
}

cmd_bundle() {
  local identifier digest
  require_env CNESDATA_GHCR
  ghcr_login
  aws_env
  tofu_init
  tofu -chdir="$TOFU_DIR" output -json api_runtime_config > "${OUT}/config-output.json"
  identifier="$(py -m deploy.release promotion-id --tree "$(tree)")"
  rm -rf "${OUT}/bundle"
  py -m deploy.bundle --record "${OUT}/release/release.json" --tree "$(tree)" \
    --promotion-id "$identifier" --compose deploy/api/compose.yaml \
    --config-output "${OUT}/config-output.json" --out "${OUT}/bundle"
  (
    cd "${OUT}/bundle"
    oras push "${CNESDATA_GHCR}/promotion:${identifier}" \
      --artifact-type application/vnd.cnesdata.promotion.v1 \
      --export-manifest ../bundle.manifest.json \
      release.json:application/vnd.cnesdata.release.v1+json \
      compose.yaml:application/yaml config.json:application/json
  )
  digest="sha256:$(sha256sum "${OUT}/bundle.manifest.json" | cut -d ' ' -f 1)"
  printf '%s/promotion@%s\n' "$CNESDATA_GHCR" "$digest" > "${OUT}/bundle.ref"
  printf 'bundle=pushed promotion_id=%s ref=%s\n' "$identifier" "$(cat "${OUT}/bundle.ref")"
}

cmd_sign() {
  require_env COSIGN_KEY_FILE COSIGN_PASSWORD
  ghcr_login
  sign-oci "$(cat "${OUT}/bundle.ref")"
}

cmd_deploy() { ssh_deploy deploy "$(cat "${OUT}/bundle.ref")"; }

cmd_rollback_api() { ssh_deploy rollback; }

cmd_rollback_dashboard() {
  if [ ! -f "${OUT}/dashboard-previous.json" ]; then
    echo "dashboard_rollback=skipped reason=not_published"
    return 0
  fi
  aws_env
  tofu_init
  py -m deploy.dashboard.rollback --previous "${OUT}/dashboard-previous.json" \
    --bucket "$(output_raw dashboard_bucket_name)" \
    --distribution-id "$(output_raw cloudfront_distribution_id)"
}

cmd_smoke_api() { py -m deploy.smoke api --base "$API_BASE"; }

cmd_smoke_release() {
  aws_env
  tofu_init
  tofu -chdir="$TOFU_DIR" output -json processor_task_definition_arns > "${OUT}/task-arns.json"
  py -m deploy.smoke release --task-arns "${OUT}/task-arns.json" --image "$(cat "${OUT}/ecr.ref")" \
    --domain "$(output_raw cloudfront_domain_name)" --dist-tar "${OUT}/dist-artifact/dist.tar"
}

# A rollback by RELEASE_TREE tags the commit that produced the deployed tree, so that
# RELEASE_TREE=prod/<tag> resolves to the same digests later.
cmd_tag() {
  local target tag header
  require_env GITHUB_TOKEN
  if [ "$(git rev-parse 'HEAD^{tree}')" = "$(tree)" ]; then
    target="$(git rev-parse HEAD)"
  else
    target="$(field commit)"
    git fetch --no-tags origin "$target"
  fi
  tag="$(git ls-remote --tags origin 'refs/tags/prod/*' | py -m deploy.release next-tag)"
  git tag "$tag" "$target"
  header="AUTHORIZATION: basic $(printf 'x-access-token:%s' "$GITHUB_TOKEN" | base64 -w0)"
  if ! GIT_CONFIG_COUNT=1 GIT_CONFIG_KEY_0="http.https://github.com/.extraheader" \
    GIT_CONFIG_VALUE_0="$header" git push origin "refs/tags/${tag}"; then
    git tag -d "$tag" >/dev/null
    fail "prod_tag=push_failed tag=${tag}"
  fi
  printf 'prod_tag=pushed tag=%s commit=%s\n' "$tag" "$target"
}

main() {
  trap cleanup EXIT
  case "${1:-}" in
    resolve | plan | ecr | apply | dashboard | bundle | sign | deploy | tag) "cmd_$1" ;;
    rollback-api | rollback-dashboard | smoke-api | smoke-release) "cmd_${1//-/_}" ;;
    *) fail "usage: promote.sh <step>" ;;
  esac
}

# Every line a step prints (crane, tofu, aws, boto3 tracebacks) reaches the job console through
# redact_account, stdout and stderr kept apart; pipefail keeps the status of the step.
{ main "$@" 2>&1 1>&3 3>&- | redact_account >&2 3>&-; } 3>&1 | redact_account
