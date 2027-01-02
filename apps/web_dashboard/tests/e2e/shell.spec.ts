import type { Page } from "@playwright/test";

import { authenticatedJson, MEMBERSHIPS, routeDiscovery } from "./fixtures/api";
import { expect, test } from "./fixtures/oidc";

const CAMPINAS = { tenant_id: "350950", municipality_name: "Campinas", role: "gestor" };
const COMPETENCIAS: Record<string, string> = { "354130": "2026-09", "350950": "2026-10" };

function overview(tenantId: string) {
  return {
    schema_version: "cnes-serving-v1",
    tenant_id: tenantId,
    run_id: `run-${tenantId}`,
    generated_at: "2026-11-08T08:42:00Z",
    competencia: COMPETENCIAS[tenantId],
    kpis: {
      match_count: 1568,
      local_only_count: 32,
      national_only_count: 18,
      conflict_count: 42,
      reconciled_row_count: 1660,
      active_professional_count: 1284,
    },
    divergence_counts: { CARGA_HORARIA: 23 },
    missing_sources: [],
  };
}

test.beforeEach(async ({ context, page, oidc }) => {
  await routeDiscovery(context);
  await context.route("**/api/v1/dashboard/memberships", (route) =>
    authenticatedJson(route, { json: [...MEMBERSHIPS, CAMPINAS] }),
  );
  await context.route("**/api/v1/dashboard/serving/cnes/overview", (route) => {
    const tenantId = route.request().headers()["x-tenant-id"] ?? "";
    return authenticatedJson(route, { json: overview(tenantId), tenantId });
  });
  await oidc.login(page);
  await expect(page).toHaveURL(/\/overview$/);
  await expect(page.getByRole("heading", { level: 1 })).toBeVisible();
});

async function expectNoHorizontalScroll(page: Page) {
  const [scroll, client] = await page.evaluate(() => [
    document.documentElement.scrollWidth,
    document.documentElement.clientWidth,
  ]);
  expect(scroll).toBeLessThanOrEqual(client ?? 0);
}

test("navegacao_lateral_troca_de_rota_e_marca_a_atual", async ({ page }) => {
  const nav = page.getByRole("navigation", { name: "Navegação principal" });
  await expect(nav.getByRole("link", { name: "Panorama" })).toHaveAttribute("aria-current", "page");
  await nav.getByRole("link", { name: "Ativar agente" }).click();
  await expect(page).toHaveURL(/\/activate$/);
  await expect(page.getByRole("heading", { name: "Ativar novo agente" })).toBeVisible();
  await expect(nav.getByRole("link", { name: "Ativar agente" })).toHaveAttribute(
    "aria-current",
    "page",
  );
});

test("teclado_pula_para_o_conteudo_e_mostra_foco_de_2px", async ({ page }) => {
  await page.reload();
  await expect(page.getByRole("heading", { level: 1 })).toBeVisible();
  await page.keyboard.press("Tab");
  const skip = page.getByRole("link", { name: "Ir para o conteúdo" });
  await expect(skip).toBeFocused();
  expect((await skip.boundingBox())?.height).toBeGreaterThanOrEqual(44);
  await page.keyboard.press("Tab");
  const panorama = page.getByRole("link", { name: "Panorama" });
  await expect(panorama).toBeFocused();
  await expect(panorama).toHaveCSS("outline-width", "2px");
  await expect(panorama).toHaveCSS("outline-style", "solid");
  await page.keyboard.press("Shift+Tab");
  await page.keyboard.press("Enter");
  await expect(page.getByRole("main")).toBeFocused();
});

for (const width of [1280, 390]) {
  test(`ordem_de_foco_do_cabecalho_segue_a_visual_a_${width}px`, async ({ page }) => {
    await page.setViewportSize({ width, height: 844 });
    const header = page.getByRole("banner");
    await expect(header.getByRole("combobox")).toBeVisible();
    const boxes: { x: number; y: number }[] = [];
    for (const control of await header.locator("a, button, select").all()) {
      if (await control.isVisible()) boxes.push((await control.boundingBox())!);
    }
    const visual = [...boxes].sort((a, b) => (Math.abs(a.y - b.y) > 20 ? a.y - b.y : a.x - b.x));
    expect(boxes.length).toBeGreaterThanOrEqual(3);
    expect(boxes).toEqual(visual);
  });
}

test("fontes_do_desenho_sao_carregadas", async ({ page }) => {
  const loaded = () =>
    page.evaluate(() => [
      ...new Set(
        [...document.fonts]
          .filter((font) => font.status === "loaded")
          .map((font) => font.family.replaceAll('"', "")),
      ),
    ]);
  await expect
    .poll(loaded)
    .toEqual(expect.arrayContaining(["Manrope", "IBM Plex Sans", "IBM Plex Mono"]));
});

test("troca_de_municipio_atualiza_competencia_e_barra_lateral", async ({ page }) => {
  const header = page.getByRole("banner");
  await expect(header.getByText("set 2026")).toBeVisible();
  await header.getByRole("combobox", { name: "Município" }).selectOption("Campinas");
  await expect(header.getByText("out 2026")).toBeVisible();
  const sidebar = page.getByRole("complementary", { name: "Painel municipal" });
  await expect(sidebar.getByText("Campinas")).toBeVisible();
  await expect(sidebar.getByText("350950")).toBeVisible();
});

test("tema_escuro_persiste_apos_recarregar", async ({ page }) => {
  await page.getByRole("button", { name: "Tema Escuro" }).click();
  await expect(page.locator("body")).toHaveCSS("background-color", "rgb(16, 26, 24)");
  await page.reload();
  await expect(page.locator("html")).toHaveClass(/dark/);
  await expect(page.getByRole("button", { name: "Tema Escuro" })).toHaveAttribute(
    "aria-pressed",
    "true",
  );
});

test("movimento_reduzido_desliga_transicoes", async ({ page }) => {
  await page.getByRole("link", { name: "Ativar agente" }).click();
  const button = page.getByRole("button", { name: "Aprovar" });
  const seconds = () =>
    button.evaluate((el) => parseFloat(getComputedStyle(el).transitionDuration));
  expect(await seconds()).toBeGreaterThan(0.1);
  await page.emulateMedia({ reducedMotion: "reduce" });
  expect(await seconds()).toBeLessThan(0.001);
});

for (const width of [360, 390]) {
  test(`menu_mobile_a_${width}px_prende_e_devolve_o_foco`, async ({ page }) => {
    await page.setViewportSize({ width, height: 844 });
    await expect(page.getByRole("complementary", { name: "Painel municipal" })).toBeHidden();
    await expectNoHorizontalScroll(page);

    const trigger = page.getByRole("button", { name: "Abrir menu" });
    await trigger.click();
    const menu = page.getByRole("dialog", { name: "Menu" });
    await expect(menu).toBeVisible();
    await expect(menu.getByText("set 2026")).toBeVisible();
    await expect(menu.getByRole("button", { name: "Fechar menu" })).toBeFocused();
    await page.keyboard.press("Shift+Tab");
    await expect(menu.getByRole("button", { name: "Sair" })).toBeFocused();
    await page.keyboard.press("Tab");
    await expect(menu.getByRole("button", { name: "Fechar menu" })).toBeFocused();
    await expectNoHorizontalScroll(page);

    await page.keyboard.press("Escape");
    await expect(menu).toBeHidden();
    await expect(trigger).toBeFocused();

    await trigger.click();
    await menu.getByRole("link", { name: "Ativar agente" }).click();
    await expect(page).toHaveURL(/\/activate$/);
    await expect(menu).toBeHidden();
    await expect(page.getByRole("heading", { name: "Ativar novo agente" })).toBeVisible();
    await expectNoHorizontalScroll(page);
  });
}

test("menu_mobile_fecha_ao_tocar_fora_e_ao_alargar_a_tela", async ({ page }) => {
  await page.setViewportSize({ width: 390, height: 844 });
  const trigger = page.getByRole("button", { name: "Abrir menu" });
  const menu = page.getByRole("dialog", { name: "Menu" });
  await trigger.click();
  await page.mouse.click(380, 400);
  await expect(menu).toBeHidden();
  await trigger.click();
  await expect(menu).toBeVisible();
  await page.setViewportSize({ width: 1280, height: 844 });
  await expect(menu).toBeHidden();
  await expect(page.getByRole("main")).toBeFocused();
  await page.getByRole("button", { name: "Tema Escuro" }).click();
  await expect(page.locator("html")).toHaveClass(/dark/);
});

test("controles_do_shell_tem_alvo_de_44px", async ({ page }) => {
  for (const width of [1280, 360]) {
    await page.setViewportSize({ width, height: 844 });
    if (width === 360) await page.getByRole("button", { name: "Abrir menu" }).click();
    const controls = page.locator("aside, header, dialog").locator("a, button, select");
    for (const control of await controls.all()) {
      if (!(await control.isVisible())) continue;
      const box = await control.boundingBox();
      const name = (await control.getAttribute("aria-label")) ?? (await control.textContent());
      expect(box!.height, `${name} a ${width}px`).toBeGreaterThanOrEqual(44);
      expect(box!.width, `${name} a ${width}px`).toBeGreaterThanOrEqual(44);
    }
  }
});
