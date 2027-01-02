import { expect, test } from "./fixtures/publicSite";

test("precos_abre_por_url_direta_com_noindex_e_valores_ilustrativos", async ({ page }) => {
  await page.goto("/precos");
  await expect(page).toHaveTitle(/Planos e preços/);
  await expect(page.getByRole("article")).toHaveCount(3);
  await expect(page.getByText("por mês · valor ilustrativo")).toHaveCount(3);
  await expect(page.locator('head meta[name="robots"]')).toHaveAttribute("content", "noindex");
});

test("noindex_de_precos_nao_vaza_para_a_pagina_inicial", async ({ page }) => {
  await page.goto("/precos");
  await page.getByRole("link", { name: "CnesData", exact: true }).click();
  await expect(page).toHaveURL(/\/$/);
  await expect(page.locator('meta[name="robots"]')).toHaveCount(0);
});

test("plano_leva_ao_contato_geral", async ({ page }) => {
  await page.goto("/precos");
  await page.getByTestId("plan-profissional").getByRole("link").click();
  await expect(page).toHaveURL(/\/contato\?interesse=contato$/);
  await expect(page.getByLabel("Interesse")).toHaveValue("contact");
});
