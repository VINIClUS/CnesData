"""Dist de produção do dashboard: client único, API absoluta, OIDC do Cognito e teto."""

from __future__ import annotations

import io
import os
import re
import shutil
import subprocess
import tarfile
from pathlib import Path

import pytest

from deploy.dashboard.candidate import read_candidate
from deploy.dashboard.oidc import compiled_oidc
from tests.deploy._cognito_contract import cognito_divergences

ROOT = Path(__file__).resolve().parents[2]
API = "https://api.cnesdata.com.br/api/v1"
MEMBER_LIMIT = 1024**2

DIST_ORACLE = r"""const {chromium} = require('@playwright/test');
const fs = require('node:fs');
const path = require('node:path');
const assert = require('node:assert/strict');
(async () => {
  const root = process.env.PRODUCTION_DIST;
  const files = fs.readdirSync(path.join(root, 'assets')).filter(p => p.endsWith('.js'));
  const clients = files.filter(p => fs.readFileSync(path.join(root, 'assets', p), 'utf8')
    .includes('function createApiFetch('));
  assert.equal(clients.length, 1, 'single_compiled_api_client');
  const vendor = /^(oidc|tanstack|react|d3|recharts|tremor|datepicker)-/;
  const application = files.filter(p => !vendor.test(p))
    .map(p => fs.readFileSync(path.join(root, 'assets', p), 'utf8')).join('\n');
  const transports = application.match(/(?<![.\w])fetch\(/g) || [];
  assert.equal(transports.length, 3, 'only_api_client_signed_s3_and_vite_preload');
  assert(files.some(p => fs.readFileSync(path.join(root, 'assets', p), 'utf8')
    .includes('"/activate/confirm"')), 'compiled_activation_required');
  const browser = await chromium.launch({headless: true});
  try {
    const page = await browser.newPage();
    await page.route('**/*', async route => {
      const url = new URL(route.request().url());
      if (url.origin !== 'http://dashboard.test') return route.abort();
      let name = url.pathname === '/' ? 'index.html' : url.pathname.slice(1);
      const file = path.join(root, name);
      if (!fs.existsSync(file)) return route.abort();
      let body = fs.readFileSync(file);
      if (name === 'assets/' + clients[0]) body = Buffer.from(body.toString() +
        '\n;globalThis.__delivery = {apiFetch, createApiFetch};');
      const type = name.endsWith('.js') ? 'text/javascript' :
        name.endsWith('.css') ? 'text/css' : 'text/html';
      await route.fulfill({body, contentType: type});
    });
    await page.goto('http://dashboard.test/');
    await page.waitForFunction(() => globalThis.__delivery);
    const seen = await page.evaluate(async () => {
      const calls = [];
      globalThis.fetch = async (url, options) => {
        calls.push({url, credentials: options.credentials,
          auth: options.headers.get('Authorization'), tenant: options.headers.get('X-Tenant-Id')});
        return new Response('{}');
      };
      const api = globalThis.__delivery.apiFetch;
      await api('/activate/confirm', {
        method: 'POST', tenantId: '354130', accessToken: 'synthetic'});
      await api('/dashboard/auth/me', {accessToken: null,
        headers: {'X-Tenant-Id': 'forged', Authorization: 'Bearer forged'}});
      for (const endpoint of ['https://foreign.test/x', '//foreign.test/x', '/../x']) {
        try { await api(endpoint, {accessToken: 'synthetic'}); throw Error('accepted_foreign'); }
        catch (e) { if (!['api_origin_mismatch', 'api_path_invalid'].includes(e.code)) throw e; }
      }
      return calls;
    });
    assert.deepEqual(seen, [
      {url: 'https://api.cnesdata.com.br/api/v1/activate/confirm', credentials: 'omit',
       auth: 'Bearer synthetic', tenant: '354130'},
      {url: 'https://api.cnesdata.com.br/api/v1/dashboard/auth/me', credentials: 'omit',
       auth: null, tenant: null}
    ]);
  } finally { await browser.close(); }
})().catch(e => { console.error(e.message); process.exit(1); });"""


def _dist_path() -> Path:
    dist = os.environ.get("PRODUCTION_DIST")
    if not dist:
        pytest.skip("production_dist=not_requested")
    return (ROOT / dist).resolve()


def _run_dist(dist: Path) -> subprocess.CompletedProcess[str]:
    node = shutil.which("node")
    if node is None:
        pytest.fail("dist_tool_missing=node")
    return subprocess.run(  # noqa: S603 -- Executes the checked-in dist oracle.
        [node, "-e", DIST_ORACLE],
        cwd=ROOT / "apps/web_dashboard",
        env=dict(os.environ, PRODUCTION_DIST=str(dist)),
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )


def test_dist_usa_api_absoluta_client_unico_e_headers_escopados() -> None:
    result = _run_dist(_dist_path())
    assert result.returncode == 0, result.stderr


@pytest.mark.parametrize(
    "base", ["/api/v1", "https://foreign.test/api/v1"], ids=["relativa", "outra-origem"]
)
def test_dist_recusa_bytes_compilados_com_api_errada(tmp_path: Path, base: str) -> None:
    copied = tmp_path / "dist"
    shutil.copytree(_dist_path(), copied)
    for path in copied.rglob("*.js"):
        path.write_text(path.read_text().replace(API, base))
    result = _run_dist(copied)
    assert result.returncode != 0


def test_dist_cada_chave_cabe_no_contrato_e_no_teto_por_arquivo() -> None:
    raw = io.BytesIO()
    with tarfile.open(fileobj=raw, mode="w") as archive:
        archive.add(_dist_path(), arcname=".")
    objects = read_candidate(raw.getvalue()).objects
    assert {"index.html", "theme-init.js"} <= {item.key for item in objects}
    assert [(item.key, item.size) for item in objects if item.size > MEMBER_LIMIT] == []


def _compiled_oidc(dist: Path) -> dict[str, set[str]]:
    return compiled_oidc({path.name: path.read_bytes() for path in (dist / "assets").glob("*.js")})


def test_dist_compila_o_oidc_do_cognito_de_producao() -> None:
    assert cognito_divergences(_compiled_oidc(_dist_path())) == []


@pytest.mark.parametrize(
    ("name", "value"),
    [
        ("VITE_OIDC_AUTHORITY", "https://cnesdata.com.br/idp/realms/cnesdata"),
        ("VITE_OIDC_CLIENT_ID", ""),
        ("VITE_OIDC_DOMAIN", "https://cnesdata-outro.auth.us-east-2.amazoncognito.com"),
        ("VITE_OIDC_REDIRECT_URI", "https://cnesdata.com.br/callback"),
    ],
    ids=["keycloak", "client-vazio", "outro-prefixo", "outro-callback"],
)
def test_dist_recusa_oidc_vazio_ou_fora_do_cognito(tmp_path: Path, name: str, value: str) -> None:
    copied = tmp_path / "dist"
    shutil.copytree(_dist_path(), copied)
    entry = re.compile(rf'("?{name}"?\s*:\s*")[^"]*"')
    for path in (copied / "assets").glob("*.js"):
        path.write_text(entry.sub(lambda match: f'{match[1]}{value}"', path.read_text()))
    assert cognito_divergences(_compiled_oidc(copied)) == [name]
