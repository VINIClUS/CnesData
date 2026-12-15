#!/usr/bin/env bash
# Gates do env/prod com credencial AWS real no ambiente:
# gate-a <tfvars> | gate-b <tfvars> sha256:<64hex>. O tfvars real é privado, fora do repo.
set -euo pipefail
umask 077

usage() {
  echo "error usage=gate-a_<tfvars>|gate-b_<tfvars>_<digest> reason=$1" >&2
  exit 2
}

mode="${1:-}"
case "${mode}" in
  gate-a | gate-b) ;;
  *) usage mode ;;
esac
[ -f "${2:-}" ] || usage tfvars_missing
tfvars="$(realpath -e "$2")"
fixture=""
digest=""
if [ "${mode}" = gate-a ]; then
  [ -f "${CNESDATA_LIVE_CONFIG:-}" ] || usage CNESDATA_LIVE_CONFIG_missing
  fixture="${CNESDATA_LIVE_CONFIG}"
else
  digest="${3:-}"
  [ -n "${digest}" ] || usage digest_missing
fi
repo="$(git -C "$(dirname "$0")" rev-parse --show-toplevel)"
root="${repo}/infra/opentofu/env/prod"
gates="${repo}/scripts/opentofu/prod_gates.py"
python3 -I "${repo}/scripts/opentofu/check_prod_inputs_privacy.py" "${tfvars}"
work="${GATES_WORKDIR:?GATES_WORKDIR=<diretório privado vazio>}"
bucket="${CNESDATA_TOFU_BACKEND_BUCKET:?CNESDATA_TOFU_BACKEND_BUCKET=<bucket do state>}"
region="${CNESDATA_AWS_REGION:-us-east-2}"

mkdir -p "${work}"
export TF_DATA_DIR="${work}/tofu-data"
backend=(-backend-config="bucket=${bucket}" -backend-config="region=${region}")
if [ -n "${CNESDATA_TOFU_BACKEND_KMS_KEY_ID:-}" ]; then
  backend+=(-backend-config="kms_key_id=${CNESDATA_TOFU_BACKEND_KMS_KEY_ID}")
fi
# tofu output stays in private logs: the plan and its outputs carry account identifiers.
quiet() {
  local step="$1" log="${work}/${mode}.$1.log"
  shift
  if ! tofu -chdir="${root}" "$@" >"${log}" 2>&1; then
    echo "error tofu=${step} log=${log}" >&2
    exit 1
  fi
}
quiet init init -input=false -lockfile=readonly -reconfigure "${backend[@]}"

tofu -chdir="${root}" show -json >"${work}/state.json" 2>"${work}/${mode}.show-state.log"
live="$(python3 -I "${gates}" live-digest "${work}/state.json")"
echo "live_digest=${live}"

if [ "${mode}" = gate-a ]; then
  digest="${live}"
elif [ "${digest}" = "${live}" ]; then
  echo "error gate_b_digest=equals_live" >&2
  exit 2
fi
echo "plan_digest=${digest}"

plan="${work}/${mode}.tfplan"
quiet plan plan -input=false -lock-timeout=120s \
  -var-file="${tfvars}" -var "image_digest=${digest}" -out="${plan}"
tofu -chdir="${root}" show -json "${plan}" >"${work}/${mode}.json" 2>"${work}/${mode}.show-plan.log"

status=0
if [ "${mode}" = gate-a ]; then
  python3 -I "${gates}" gate-a "${work}/gate-a.json" || status=$?
  python3 -I "${gates}" config "${work}/gate-a.json" "${fixture}" || status=$?
else
  python3 -I "${gates}" gate-b "${work}/gate-b.json" "${digest}" || status=$?
fi
exit "${status}"
