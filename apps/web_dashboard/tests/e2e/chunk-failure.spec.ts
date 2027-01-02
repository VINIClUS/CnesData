import type { BrowserContext, Page } from "@playwright/test";

import { routeDiscovery } from "./fixtures/api";
import { expect, test } from "./fixtures/oidc";

const CHUNK = "**/assets/_app_activate-*.js";

test.use({ productionBuild: true });

test.beforeEach(async ({ context, page, oidc }) => {
  await routeDiscovery(context);
  await oidc.login(page);
  await expect(page.getByRole("heading", { level: 1 })).toBeVisible();
});

async function failChunk(context: BrowserContext, times?: number) {
  await context.route(CHUNK, (route) => route.fulfill({ status: 503, body: "" }), { times });
}

function countLoads(page: Page) {
  const loads: string[] = [];
  page.on("domcontentloaded", () => loads.push(page.url()));
  return loads;
}

test("chunk_indisponivel_mostra_falha_no_shell_e_recarrega_uma_vez", async ({ context, page }) => {
  await failChunk(context);
  const loads = countLoads(page);
  await page.getByRole("link", { name: "Ativar agente" }).click();

  const alert = page.getByRole("main").getByRole("alert");
  await expect(alert).toContainText("Não foi possível abrir esta página.");
  await expect(page.getByText(/went wrong|dynamically imported|assets\//)).toHaveCount(0);
  await page.waitForLoadState("networkidle");
  expect(loads).toHaveLength(1);

  const nav = page.getByRole("navigation", { name: "Navegação principal" });
  await nav.getByRole("link", { name: "Panorama" }).click();
  await expect(page.getByRole("heading", { name: "Visão geral" })).toBeVisible();
  await nav.getByRole("link", { name: "Ativar agente" }).click();
  await expect(alert).toBeVisible();
  expect(loads).toHaveLength(1);

  await context.unroute(CHUNK);
  await alert.getByRole("button", { name: "Recarregar página" }).click();
  await expect(page.getByRole("heading", { name: "Ativar novo agente" })).toBeVisible();
  expect(loads).toHaveLength(2);
});

test("falha_passageira_do_chunk_se_resolve_sozinha", async ({ context, page }) => {
  await failChunk(context, 1);
  const loads = countLoads(page);
  await page.getByRole("link", { name: "Ativar agente" }).click();
  await expect(page.getByRole("heading", { name: "Ativar novo agente" })).toBeVisible();
  expect(loads).toHaveLength(1);
});
