import { expect, test } from "@playwright/test";

import { LOGIN_BUTTON, LOGIN_EMAIL } from "./fixtures/oidc";

test("usuario_anonimo_e_redirecionado_para_login", async ({ page }) => {
  await page.goto("/overview");
  await expect(page).toHaveURL(/\/login$/);
  await expect(page).toHaveTitle("Entrar | CnesData");
  await expect(page.getByRole("button", { name: LOGIN_BUTTON })).toBeVisible();
});

test("submit_sem_oidc_configurado_mostra_alerta", async ({ page }) => {
  test.skip(Boolean(process.env.VITE_OIDC_AUTHORITY), "OIDC configurado: redirecionaria ao IdP");
  await page.goto("/login");
  await page.getByLabel(LOGIN_EMAIL).fill("gestor@municipio.gov.br");
  await page.getByRole("button", { name: LOGIN_BUTTON }).click();
  await expect(page.getByRole("alert")).toHaveText(
    "Não foi possível iniciar o login. Tente novamente.",
  );
});

test("painel_lateral_rotula_numeros_como_demonstrativos", async ({ page }) => {
  await page.goto("/login");
  const figures = page.getByRole("figure", { name: "Dados demonstrativos" });
  await expect(figures).toContainText("1.642 vínculos");
  await expect(page.locator('input[type="password"]')).toHaveCount(0);
});

for (const width of [320, 360, 800]) {
  test(`sem_corte_e_com_alvos_de_44px_a_${width}px`, async ({ page }) => {
    await page.setViewportSize({ width, height: 740 });
    await page.goto("/login");
    await page.getByRole("button", { name: "Menu", exact: true }).click();
    const nav = page.getByRole("navigation", { name: "Menu de navegação" });
    await expect(nav.getByRole("link", { name: "Solicitar acesso" })).toBeVisible();
    const scroll = await page.evaluate(() => document.documentElement.scrollWidth);
    expect(scroll).toBeLessThanOrEqual(width);
    const targets = await page.locator("a:visible, button:visible, input:visible").all();
    expect(targets.length).toBeGreaterThan(8);
    for (const target of targets) {
      const box = (await target.boundingBox())!;
      const label = await target.evaluate((el) => el.outerHTML.slice(0, 120));
      expect(box.height, label).toBeGreaterThanOrEqual(44);
      expect(box.width, label).toBeGreaterThanOrEqual(44);
      expect(box.x, label).toBeGreaterThanOrEqual(0);
      expect(box.x + box.width, label).toBeLessThanOrEqual(width);
    }
  });
}

for (const width of [320, 360]) {
  test(`botao_de_tema_mantem_44px_a_${width}px`, async ({ page }) => {
    await page.setViewportSize({ width, height: 740 });
    await page.goto("/");
    const box = await page.getByRole("button", { name: "Alternar tema" }).boundingBox();
    expect(box!.width).toBeGreaterThanOrEqual(44);
    expect(box!.height).toBeGreaterThanOrEqual(44);
  });
}
