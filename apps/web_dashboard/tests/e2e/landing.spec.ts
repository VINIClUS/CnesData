import { expect, test } from "./fixtures/publicSite";

test("cta_principal_leva_a_plataforma", async ({ page }) => {
  await page.goto("/");
  await page.getByRole("link", { name: "Conhecer a plataforma" }).click();
  await expect(page).toHaveURL(/\/recursos$/);
  await expect(page.getByRole("heading", { level: 1 })).toHaveText(/Do dado disperso/);
});

for (const name of ["Conversar sobre um piloto", "Conversar com o projeto"]) {
  test(`cta_${name.replaceAll(" ", "_")}_leva_ao_assunto_piloto`, async ({ page }) => {
    await page.goto("/");
    await page.getByRole("link", { name, exact: true }).click();
    await expect(page).toHaveURL(/\/contato\?interesse=piloto$/);
    await expect(page.getByLabel("Interesse")).toHaveValue("pilot");
  });
}

test("acessar_painel_leva_ao_login", async ({ page }) => {
  await page.goto("/");
  await page.getByRole("link", { name: "Acessar painel" }).click();
  await expect(page).toHaveURL(/\/login$/);
});

test("numeros_de_exemplo_sao_rotulados", async ({ page }) => {
  for (const [path, panels] of [
    ["/", 1],
    ["/recursos", 2],
  ] as const) {
    await page.goto(path);
    await expect(page.getByText(/· dados demonstrativos$/)).toHaveCount(panels);
  }
});
