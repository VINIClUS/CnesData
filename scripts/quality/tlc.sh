#!/usr/bin/env bash
# Checks every TLA+ model of a directory with a pinned TLC: a base model must pass, and a
# *Mutant* model must fail with exactly the violation declared by its "\* expect" line.
set -euo pipefail

models="$(cd "${1:?usage: tlc.sh <models_dir>}" && pwd)"
version=v1.7.4
sha256=936a262061c914694dfd669a543be24573c45d5aa0ff20a8b96b23d01e050e88
url="https://github.com/tlaplus/tlaplus/releases/download/${version}/tla2tools.jar"
cache="${TLA_CACHE:-$HOME/.cache/tla}/${version}"
jar="${cache}/tla2tools.jar"
workers="${TLC_WORKERS:-2}"

verify() {
  printf '%s  %s\n' "$sha256" "$1" | sha256sum --check --strict --quiet
}

mkdir -p "$cache"
if [ ! -f "$jar" ]; then
  curl --fail --silent --show-error --location --proto '=https' --output "${jar}.$$" "$url"
  verify "${jar}.$$"
  mv "${jar}.$$" "$jar"
fi
verify "$jar"
command -v java >/dev/null || { printf 'tlc_java_missing\n' >&2; exit 2; }

work="$(mktemp -d "${cache}/run.XXXXXX")"
trap 'rm -rf "$work"' EXIT
mkdir "${work}/models"
cp -r "$models/." "${work}/models/"
checked=0
failures=0

report() {
  printf '%s model=%s expected=%s observed=%s\n' "$1" "$2" "$3" "$4"
  [ "$1" = PASS ] || failures=$((failures + 1))
}

observed_violation() {
  local rc="$1" log="$2" name
  case "$rc" in
    0) grep -q '^Model checking completed. No error has been found.$' "$log" && echo pass ||
      echo unconfirmed-pass ;;
    12) name="$(sed -n 's/^Error: Invariant \(.*\) is violated\.$/\1/p' "$log" | head -n 1)"
      echo "invariant:${name}" ;;
    13) name="$(sed -n 's/^Error: Action property \(.*\) is violated\.$/\1/p' "$log" | head -n 1)"
      echo "property:${name}" ;;
    *) echo "error-${rc}" ;;
  esac
}

check_model() {
  local name="$1" expected=pass declared rc=0 observed log="${work}/$1.log"
  declared="$(sed -n 's/^\\\* expect \([a-z]*:[A-Za-z0-9_]*\)$/\1/p' "${models}/${name}.cfg")"
  if [[ "$name" == *Mutant* ]]; then
    if [ "$(printf '%s\n' "$declared" | grep -c .)" -ne 1 ]; then
      report FAIL "$name" one-expectation "${declared:-none}"
      return
    fi
    expected="$declared"
  fi
  (cd "${work}/models" && java -XX:+UseParallelGC "-Djava.io.tmpdir=${work}" -cp "$jar" tlc2.TLC \
    -workers "$workers" -metadir "${work}/states/${name}" -config "${name}.cfg" "${name}.tla") \
    >"$log" 2>&1 || rc=$?
  observed="$(observed_violation "$rc" "$log")"
  if [ "$observed" = "$expected" ]; then
    report PASS "$name" "$expected" "$observed"
  else
    report FAIL "$name" "$expected" "$observed"
    tail -n 60 "$log"
  fi
}

for path in "$models"/*.tla "$models"/*.cfg; do
  [ -e "$path" ] || continue
  stem="${path%.*}"
  if [ ! -f "${stem}.tla" ] || [ ! -f "${stem}.cfg" ]; then
    report FAIL "$(basename "$path")" module-and-cfg unpaired
  fi
done
for path in "$models"/*.cfg; do
  [ -f "${path%.cfg}.tla" ] || continue
  checked=$((checked + 1))
  check_model "$(basename "$path" .cfg)"
done

printf 'tlc_summary checked=%s failures=%s\n' "$checked" "$failures"
[ "$checked" -gt 0 ] && [ "$failures" -eq 0 ]
