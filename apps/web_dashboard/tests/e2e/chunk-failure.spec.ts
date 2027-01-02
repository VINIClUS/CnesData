import type { Page } from "@playwright/test";

import { routeDiscovery } from "./fixtures/api";
import { expect, test } from "./fixtures/oidc";

const CHUNK = "**/assets/_app_activate-*.js";
const LEAK = /went wrong|dynamically imported|Cannot read|assets\//;

test.use({ productionBuild: true });

function countLoads(page: Page) {
  const loads: string[] = [];
  page.on("domcontentloaded", () => loads.push(page.url()));
  return loads;
}

test.describe("área logada", () => {
  test.beforeEach(async ({ context, page, oidc }) => {
    await routeDiscovery(context);
    await oidc.login(page);
    await expect(page.getByRole("heading", { level: 1 })).toBeVisible();
  });

  test("sem_rede_mostra_aviso_no_shell_e_abre_quando_a_rede_volta", async ({ context, page }) => {
    const loads = countLoads(page);
    await context.setOffline(true);
    await page.getByRole("link", { name: "Ativar agente" }).click();

    const alert = page.getByRole("main").getByRole("alert");
    await expect(alert).toContainText("Não foi possível abrir esta página.");
    await expect(alert).toContainText("Você está sem conexão.");
    await expect(page.getByText(LEAK)).toHaveCount(0);
    const reload = alert.getByRole("button", { name: "Recarregar página" });
    await expect(reload).toHaveAttribute("aria-disabled", "true");
    await reload.press("Enter");
    await expect(alert).toBeVisible();
    expect(loads).toEqual([]);

    await context.setOffline(false);
    await expect(alert).not.toContainText("Você está sem conexão.");
    await reload.click();
    await expect(page.getByRole("heading", { name: "Ativar novo agente" })).toBeVisible();
    expect(loads).toHaveLength(1);
  });

  test("verificacao_de_acesso_sem_rede_mantem_o_shell", async ({ context, page }) => {
    const loads = countLoads(page);
    const memberships = "**/api/v1/dashboard/memberships";
    await context.route(memberships, (route) => route.abort("internetdisconnected"));
    await context.setOffline(true);
    await page.getByRole("link", { name: "Ativar agente" }).click();
    await expect(page.getByRole("main").getByRole("alert")).toContainText("Você está sem conexão.");

    await context.unroute(memberships);
    await routeDiscovery(context);
    await context.setOffline(false);
    await page.getByRole("link", { name: "Ativar agente" }).click();
    await expect(page.getByRole("heading", { name: "Ativar novo agente" })).toBeVisible();
    expect(loads).toEqual([]);
  });

  test("estaticos_fora_do_ar_nao_destroem_o_app_aberto", async ({ context, page }) => {
    await context.route(CHUNK, (route) => route.fulfill({ status: 503, body: "" }));
    const loads = countLoads(page);
    await page.getByRole("link", { name: "Ativar agente" }).click();
    await expect(page.getByRole("main").getByRole("alert")).toBeVisible();
    await expect(page.getByText(LEAK)).toHaveCount(0);

    await page.getByRole("link", { name: "Panorama" }).click();
    await expect(page.getByRole("heading", { name: "Visão geral" })).toBeVisible();
    expect(loads).toEqual([]);

    await page.getByRole("link", { name: "Ativar agente" }).click();
    await context.unroute(CHUNK);
    await page.getByRole("button", { name: "Recarregar página" }).click();
    await expect(page.getByRole("heading", { name: "Ativar novo agente" })).toBeVisible();
    expect(loads).toHaveLength(1);
  });
});

test("pagina_publica_sem_rede_mostra_aviso_e_abre_quando_a_rede_volta", async ({
  context,
  page,
}) => {
  await page.goto("/");
  await expect(page.getByRole("heading", { level: 1 })).toBeVisible();
  const loads = countLoads(page);
  await context.setOffline(true);
  await page
    .getByRole("navigation", { name: "Principal", exact: true })
    .getByRole("link", { name: "Sobre" })
    .click();
  await expect(page.getByRole("alert")).toContainText("Você está sem conexão.");
  expect(loads).toEqual([]);

  await context.setOffline(false);
  await page.getByRole("button", { name: "Recarregar página" }).click();
  await expect(
    page.getByRole("heading", { level: 1, name: "Por que o CnesData está sendo desenvolvido" }),
  ).toBeVisible();
  expect(loads).toHaveLength(1);
});
