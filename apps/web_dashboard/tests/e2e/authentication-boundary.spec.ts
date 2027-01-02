import type { BrowserContext, Request } from "@playwright/test";

import { AWS_ME, MEMBERSHIPS } from "./fixtures/api";
import { ACCESS_TOKEN, LOGIN_BUTTON, expect, test } from "./fixtures/oidc";

const ME_PATH = "/api/v1/dashboard/auth/me";
const MEMBERSHIPS_PATH = "/api/v1/dashboard/memberships";
const SERVING_PATH = "/api/v1/dashboard/serving/cnes/overview";
const OVERVIEW = {
  schema_version: "cnes-serving-v1",
  tenant_id: "354130",
  run_id: "run-v1",
  generated_at: "2026-01-31T23:59:59Z",
  competencia: "2026-01",
  kpis: {
    match_count: 3,
    local_only_count: 2,
    national_only_count: 2,
    conflict_count: 1,
    reconciled_row_count: 7,
    active_professional_count: 6,
  },
  divergence_counts: {},
  missing_sources: [],
};

async function apiBoundary(
  context: BrowserContext,
  memberships: unknown = MEMBERSHIPS,
  acceptedToken = ACCESS_TOKEN,
) {
  const requests: Request[] = [];
  await context.route("**/api/v1/**", async (route) => {
    const request = route.request();
    requests.push(request);
    if (request.headers().authorization !== `Bearer ${acceptedToken}`) {
      await route.fulfill({ status: 401, json: { detail: "invalid_token" } });
      return;
    }
    const path = new URL(request.url()).pathname;
    const bodies: Record<string, unknown> = {
      [ME_PATH]: AWS_ME,
      [MEMBERSHIPS_PATH]: memberships,
      [SERVING_PATH]: OVERVIEW,
    };
    await route.fulfill({ status: path in bodies ? 200 : 404, json: bodies[path] ?? {} });
  });
  return requests;
}

function expectDiscoveryBearer(requests: Request[]) {
  const discovery = requests.filter((r) =>
    [ME_PATH, MEMBERSHIPS_PATH].includes(new URL(r.url()).pathname),
  );
  expect(discovery.length).toBeGreaterThan(0);
  for (const request of discovery) {
    expect(request.headers().authorization).toBe(`Bearer ${ACCESS_TOKEN}`);
    expect(request.headers()["x-tenant-id"]).toBeUndefined();
    expect(request.headers().cookie).toBeUndefined();
  }
}

test("http_200_sem_sessao_oidc_nao_autentica_nem_libera_produto", async ({
  context,
  page,
  oidc,
}) => {
  const requests: Request[] = [];
  await context.route("**/api/v1/**", (route) => {
    requests.push(route.request());
    return route.fulfill({ json: AWS_ME });
  });
  await page.goto("/overview");
  await expect(page).toHaveURL(/\/login$/);
  await expect(page.getByRole("button", { name: LOGIN_BUTTON })).toBeVisible();
  expect(requests).toEqual([]);
  expect(oidc.exchanges()).toBe(0);
});

test("sessao_oidc_real_envia_bearer_e_libera_produto", async ({ context, page, oidc }) => {
  const requests = await apiBoundary(context);
  await oidc.login(page);
  await expect(page).toHaveURL(/\/overview$/);
  await expect(page.getByRole("heading", { name: "Visão geral" })).toBeVisible();
  await expect(page.getByRole("complementary").getByText(AWS_ME.display_name)).toBeVisible();
  await expect(page.getByRole("banner").getByText("Presidente Epitácio")).toBeVisible();
  expectDiscoveryBearer(requests);
  const product = requests.filter((r) => new URL(r.url()).pathname === SERVING_PATH);
  expect(product.length).toBeGreaterThan(0);
  for (const request of product) {
    expect(request.headers().authorization).toBe(`Bearer ${ACCESS_TOKEN}`);
    expect(request.headers()["x-tenant-id"]).toBe("354130");
  }
});

test("sessao_oidc_sem_memberships_vai_para_acesso_pendente", async ({ context, page, oidc }) => {
  const requests = await apiBoundary(context, []);
  await oidc.login(page);
  await expect(page).toHaveURL(/\/access-pending$/);
  await expect(page.getByRole("heading", { name: "Acesso pendente" })).toBeVisible();
  expectDiscoveryBearer(requests);
  expect(requests.some((r) => new URL(r.url()).pathname === SERVING_PATH)).toBe(false);
});

test("http_401_com_sessao_oidc_nao_libera_produto", async ({ context, page, oidc }) => {
  const requests = await apiBoundary(context, MEMBERSHIPS, "different-accepted-token");
  const rejected = page.waitForResponse((r) => r.url().endsWith(ME_PATH) && r.status() === 401);
  await oidc.login(page);
  await rejected;
  await expect(page).toHaveURL(/\/login$/);
  await expect(page.getByRole("heading", { name: "Visão geral" })).toHaveCount(0);
  expectDiscoveryBearer(requests);
  expect(requests.every((r) => new URL(r.url()).pathname === ME_PATH)).toBe(true);
});

test("token_oidc_expirado_nao_envia_bearer_nem_libera_produto", async ({ context, page, oidc }) => {
  const requests = await apiBoundary(context);
  await oidc.login(page, 0);
  await expect(page).toHaveURL(/\/login$/);
  await expect(page.getByRole("button", { name: LOGIN_BUTTON })).toBeVisible();
  expect(requests).toEqual([]);
});

test("reload_reusa_sessao_do_sdk_sem_novo_login", async ({ context, page, oidc }) => {
  const requests = await apiBoundary(context);
  await oidc.login(page);
  await expect(page.getByRole("heading", { name: "Visão geral" })).toBeVisible();
  const beforeReload = requests.length;
  await page.reload();
  await expect(page.getByRole("heading", { name: "Visão geral" })).toBeVisible();
  expect(oidc.exchanges()).toBe(1);
  expectDiscoveryBearer(requests.slice(beforeReload));
});
