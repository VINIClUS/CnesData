import type { Page } from "@playwright/test";

import { PUBLIC_PATHS, expect, test } from "./fixtures/publicSite";

const mainNav = (page: Page) => page.getByRole("navigation", { name: "Principal", exact: true });

const overflow = (page: Page) =>
  page.evaluate(() => document.documentElement.scrollWidth - document.documentElement.clientWidth);

const clippedText = (page: Page) =>
  page.evaluate(() =>
    [...document.querySelectorAll<HTMLElement>("h1,h2,h3,p,a,button,dt,dd,li,label,span")]
      .filter((el) => el.checkVisibility() && el.textContent?.trim())
      .filter((el) => {
        const { left, right } = el.getBoundingClientRect();
        return left < 0 || right > window.innerWidth || el.scrollWidth > el.clientWidth + 1;
      })
      .filter((el) => getComputedStyle(el).display !== "inline")
      .map((el) => `${el.tagName} ${el.textContent?.trim().slice(0, 40)}`),
  );

test("navegacao_marca_pagina_ativa_foca_titulo_e_respeita_voltar", async ({ page }) => {
  await page.goto("/", { waitUntil: "networkidle" });
  await expect(page.getByRole("heading", { level: 1 })).toBeVisible();
  await expect(page.getByRole("heading", { level: 1 })).not.toBeFocused();
  for (const [name, path, title] of [
    ["Plataforma", "/recursos", "Plataforma | CnesData"],
    ["Sobre", "/sobre", "Sobre | CnesData"],
    ["Contato", "/contato", "Contato | CnesData"],
  ] as const) {
    const link = mainNav(page).getByRole("link", { name });
    await link.click();
    await expect(page).toHaveURL(new RegExp(`${path}(\\?|$)`));
    await expect(page).toHaveTitle(title);
    await expect(link).toHaveAttribute("aria-current", "page");
    await expect(page.getByRole("heading", { level: 1 })).toBeFocused();
  }
  await page.goBack();
  await expect(page).toHaveURL(/\/sobre$/);
  await expect(page.getByRole("heading", { level: 1 })).toBeFocused();
});

test("rodape_abre_a_pagina_no_topo", async ({ page }) => {
  await page.goto("/recursos");
  await page
    .getByRole("navigation", { name: "Rodapé" })
    .getByRole("link", { name: "Privacidade" })
    .click();
  await expect(
    page.getByRole("heading", { level: 1, name: "Política de privacidade" }),
  ).toBeFocused();
  expect(await page.evaluate(() => window.scrollY)).toBe(0);
});

test("menu_mobile_abre_fecha_com_escape_e_navega", async ({ page }) => {
  await page.setViewportSize({ width: 360, height: 740 });
  await page.goto("/");
  const button = page.getByRole("button", { name: "Menu", exact: true });
  const menu = page.getByRole("navigation", { name: "Menu de navegação" });
  await button.click();
  await expect(menu).toBeVisible();
  for (const link of await menu.getByRole("link").all()) {
    expect((await link.boundingBox())?.height).toBeGreaterThanOrEqual(44);
  }
  await page.keyboard.press("Escape");
  await expect(menu).toBeHidden();
  await expect(button).toBeFocused();
  await button.press("Enter");
  await page.keyboard.press("Tab");
  await expect(menu.getByRole("link", { name: "Plataforma" })).toBeFocused();
  await menu.getByRole("link", { name: "Sobre" }).click();
  await expect(page).toHaveURL(/\/sobre$/);
  await expect(menu).toBeHidden();
  await expect(button).toHaveAttribute("aria-expanded", "false");
});

for (const path of PUBLIC_PATHS) {
  test(`pagina_${path}_cabe_em_320_e_360_px_nos_dois_temas_sem_divulgar_precos`, async ({
    page,
  }) => {
    await page.goto(path);
    await expect(page.getByRole("heading", { level: 1 })).toBeVisible();
    await expect(page.locator('a[href^="/precos"]')).toHaveCount(0);
    const backgrounds = new Set<string>();
    for (const theme of ["light", "dark"]) {
      await page.evaluate((value) => localStorage.setItem("cnesdata-theme", value), theme);
      await page.reload();
      await expect(page.getByRole("heading", { level: 1 })).toBeVisible();
      for (const width of [320, 360]) {
        await page.setViewportSize({ width, height: 740 });
        expect(await overflow(page), `${theme} ${width}`).toBe(0);
      }
      backgrounds.add(await page.evaluate(() => getComputedStyle(document.body).backgroundColor));
    }
    expect(backgrounds.size).toBe(2);
  });
}

test("alternar_tema_persiste_entre_paginas", async ({ page }) => {
  await page.emulateMedia({ colorScheme: "light" });
  await page.goto("/");
  await page.getByRole("button", { name: "Alternar tema" }).click();
  await expect(page.locator("html")).toHaveClass(/dark/);
  await page.goto("/sobre");
  await expect(page.locator("html")).toHaveClass(/dark/);
});

for (const [path, name] of [
  ["/privacidade", "Por quanto tempo guardamos"],
  ["/termos", "Foro e legislação"],
  ["/ajuda", "Dúvidas sobre o CNES em si"],
] as const) {
  test(`sumario_de_${path}_leva_a_secao_e_o_link_abre_direto`, async ({ page }) => {
    await page.setViewportSize({ width: 390, height: 600 });
    await page.goto(path);
    const section = page.getByRole("heading", { level: 2, name });
    await expect(section).not.toBeInViewport();
    await page
      .getByRole("navigation", { name: "Nesta página" })
      .getByRole("link", { name })
      .click();
    await expect(page).toHaveURL(/#secao-\d+$/);
    await expect(section).toBeInViewport();
    await page.goto("/sobre");
    await page.goBack();
    await page.reload();
    await expect(section).toBeInViewport();
  });
}

for (const path of PUBLIC_PATHS) {
  test(`pagina_${path}_com_texto_a_200_por_cento_nao_corta_nem_rola_para_o_lado`, async ({
    page,
  }) => {
    await page.goto(path);
    await page.addStyleTag({ content: "html { font-size: 200% }" });
    for (const width of [320, 390]) {
      await page.setViewportSize({ width, height: 740 });
      await expect(page.getByRole("heading", { level: 1 })).toBeVisible();
      expect(await overflow(page), `${width}`).toBe(0);
      expect(await clippedText(page), `${width}`).toEqual([]);
    }
  });
}
