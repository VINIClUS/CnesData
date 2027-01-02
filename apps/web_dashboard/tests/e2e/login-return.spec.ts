import type { Page } from "@playwright/test";

import { routeDiscovery } from "./fixtures/api";
import { LOGIN_BUTTON, LOGIN_EMAIL, expect, test } from "./fixtures/oidc";

const EMAIL = "gestora@example.test";
const DETAIL = "detalhe-interno-do-idp";
const PENDING = "Concluindo seu acesso.";
const FAILED = "Não foi possível concluir o acesso.";

const isAuthorize = (url: URL) => url.pathname === "/test-idp/authorize";

async function submitAndCaptureAuthorize(page: Page, email?: string) {
  await page.goto("/login");
  if (email) await page.getByLabel(LOGIN_EMAIL).fill(email);
  const request = page.waitForRequest((r) => isAuthorize(new URL(r.url())));
  await page.getByRole("button", { name: LOGIN_BUTTON }).click();
  return new URL((await request).url()).searchParams;
}

async function returnWith(page: Page, params: (state: string) => Record<string, string>) {
  await page.route(isAuthorize, (route) => {
    const url = new URL(route.request().url());
    const query = new URLSearchParams(params(url.searchParams.get("state")!));
    const location = `${url.origin}/auth/callback?${query}`;
    return route.fulfill({ status: 302, headers: { location } });
  });
}

async function expectFailure(page: Page) {
  await expect(page.getByRole("heading", { name: FAILED })).toBeFocused();
  await expect(page).toHaveTitle("Acesso | CnesData");
  await expect(page.locator("body")).not.toContainText(DETAIL);
  await expect(page.locator("body")).not.toContainText("state");
  const sessions = await page.evaluate(() =>
    Object.keys(sessionStorage).filter((k) => k.startsWith("oidc.user:")),
  );
  expect(sessions).toEqual([]);
  await page.getByRole("link", { name: "Voltar para entrar" }).click();
  await expect(page).toHaveURL(/\/login$/);
  await expect(page.getByRole("heading", { name: "Acesse sua rede." })).toBeFocused();
}

test("entrar_com_email_envia_login_hint_e_conclui_sem_piscar_falha", async ({
  context,
  page,
  oidc,
}) => {
  await routeDiscovery(context);
  let release = () => {};
  const held = new Promise<void>((resolve) => (release = resolve));
  await page.route("**/test-idp/token", async (route) => {
    await held;
    await route.fallback();
  });
  const query = await submitAndCaptureAuthorize(page, EMAIL);
  expect(query.get("login_hint")).toBe(EMAIL);
  await expect(page.getByRole("heading", { name: PENDING })).toBeVisible();
  await expect(page.getByRole("heading", { name: FAILED })).toHaveCount(0);
  release();
  await expect(page).toHaveURL(/\/overview$/);
  expect(oidc.exchanges()).toBe(1);
});

test("entrar_sem_email_nao_envia_login_hint", async ({ context, page, oidc }) => {
  await routeDiscovery(context);
  const query = await submitAndCaptureAuthorize(page);
  expect(query.has("login_hint")).toBe(false);
  await expect(page).toHaveURL(/\/overview$/);
  expect(oidc.exchanges()).toBe(1);
});

test("email_nao_e_persistido_nem_registrado_no_console", async ({ page, oidc }) => {
  const logs: string[] = [];
  page.on("console", (message) => logs.push(message.text()));
  await page.route(isAuthorize, (route) => route.fulfill({ status: 204 }));
  await submitAndCaptureAuthorize(page, EMAIL);
  const stored = await page.evaluate(() =>
    JSON.stringify([{ ...localStorage }, { ...sessionStorage }]),
  );
  expect(stored).toContain("code_verifier");
  expect(stored).not.toContain(EMAIL);
  expect(logs.join("\n")).not.toContain(EMAIL);
  expect(oidc.exchanges()).toBe(0);
});

test("retorno_cancelado_mostra_falha_sem_detalhe", async ({ page, oidc }) => {
  await returnWith(page, (state) => ({ state, error: "access_denied", error_description: DETAIL }));
  await submitAndCaptureAuthorize(page);
  await expectFailure(page);
  expect(oidc.exchanges()).toBe(0);
});

test("state_invalido_mostra_falha_sem_trocar_codigo", async ({ page, oidc }) => {
  await returnWith(page, () => ({ state: "forjado", code: DETAIL }));
  await submitAndCaptureAuthorize(page);
  await expectFailure(page);
  expect(oidc.exchanges()).toBe(0);
});

test("entrar_somente_pelo_teclado", async ({ context, page, oidc }) => {
  await routeDiscovery(context);
  await page.goto("/login");
  await expect(page.getByRole("heading", { name: "Acesse sua rede." })).toBeFocused();
  await page.keyboard.press("Tab");
  await expect(page.getByLabel(LOGIN_EMAIL)).toBeFocused();
  await page.keyboard.type(EMAIL);
  await page.keyboard.press("Tab");
  await expect(page.getByRole("button", { name: LOGIN_BUTTON })).toBeFocused();
  await page.keyboard.press("Enter");
  await expect(page).toHaveURL(/\/overview$/);
  expect(oidc.exchanges()).toBe(1);
});

test("sessao_ativa_em_login_redireciona_ao_painel", async ({ context, page, oidc }) => {
  await routeDiscovery(context);
  await oidc.login(page);
  await expect(page).toHaveURL(/\/overview$/);
  await page.goto("/login");
  await expect(page).toHaveURL(/\/overview$/);
  expect(oidc.exchanges()).toBe(1);
});

for (const width of [320, 360])
  test(`falha_cabe_em_${width}px`, async ({ page, oidc }) => {
    await page.setViewportSize({ width, height: 740 });
    await page.goto("/auth/callback?state=forjado&code=x");
    await expect(page.getByRole("heading", { name: FAILED })).toBeVisible();
    const scroll = await page.evaluate(() => document.documentElement.scrollWidth);
    expect(scroll).toBeLessThanOrEqual(width);
    const box = await page.getByRole("link", { name: "Voltar para entrar" }).boundingBox();
    expect(box!.height).toBeGreaterThanOrEqual(44);
    expect(oidc.exchanges()).toBe(0);
  });
