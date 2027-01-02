import { authenticatedJson, routeDiscovery } from "./fixtures/api";
import { expect, test } from "./fixtures/oidc";

import type { components } from "@/api/generated";

type ErrorDetail = components["schemas"]["ErrorDetail"];

const ACTIVATE_PATH = "/api/v1/activate/confirm";
const LEGACY_PATH = "/activate/confirm";

test.beforeEach(async ({ context, page, oidc }) => {
  await routeDiscovery(context);
  await context.route(`**${ACTIVATE_PATH}`, (r) =>
    authenticatedJson(r, {
      json: { status: "approved", expires_in_seconds: 300 },
      tenantId: "354130",
    }),
  );
  await oidc.login(page);
  await expect(page).toHaveURL(/\/overview$/);
});

test("gestor_aprova_user_code_e_ve_sucesso", async ({ page }) => {
  const paths: string[] = [];
  page.on("request", (request) => paths.push(new URL(request.url()).pathname));
  const confirm = page.waitForRequest(`**${ACTIVATE_PATH}`);

  await page.goto("/activate");
  await page.getByLabel("Código de ativação").fill("WDJB-MJHT");
  await page.getByRole("button", { name: "Aprovar" }).click();

  await expect(page.getByText("Agente aprovado")).toBeVisible();
  const request = await confirm;
  expect(request.method()).toBe("POST");
  expect(request.postDataJSON()).toEqual({ user_code: "WDJB-MJHT", tenant_id: "354130" });
  expect(request.headers()["x-tenant-id"]).toBe("354130");
  expect(paths).not.toContain(LEGACY_PATH);
});

for (const { caso, detail, mensagem } of [
  {
    caso: "expirado",
    detail: "user_code_expired",
    mensagem: "Este código expirou. Gere um novo código na origem.",
  },
  { caso: "invalido", detail: "user_code_invalid", mensagem: "Confira o código informado." },
]) {
  test(`codigo_${caso}_mostra_mensagem_e_mantem_o_campo`, async ({ context, page }) => {
    const json: ErrorDetail = { detail };
    await context.route(`**${ACTIVATE_PATH}`, (r) =>
      authenticatedJson(r, { status: 400, json, tenantId: "354130" }),
    );

    await page.goto("/activate");
    await page.getByLabel("Código de ativação").fill("WDJB-MJHT");
    await page.getByRole("button", { name: "Aprovar" }).click();

    await expect(page.getByText(mensagem, { exact: true })).toBeVisible();
    await expect(page.getByLabel("Código de ativação")).toHaveValue("WDJB-MJHT");
    await expect(page.getByText("Agente aprovado")).toBeHidden();
  });
}

test("falha_de_rede_preserva_o_codigo_e_permite_tentar_de_novo", async ({ context, page }) => {
  await context.route(`**${ACTIVATE_PATH}`, (r) => r.abort("connectionfailed"), { times: 1 });

  await page.goto("/activate");
  await page.getByLabel("Código de ativação").fill("WDJB-MJHT");
  await page.getByRole("button", { name: "Aprovar" }).click();

  await expect(page.getByText("Não foi possível autorizar agora.", { exact: true })).toBeVisible();
  await expect(page.getByLabel("Código de ativação")).toHaveValue("WDJB-MJHT");

  await page.getByRole("button", { name: "Aprovar" }).click();
  await expect(page.getByText("Agente aprovado")).toBeVisible();
});
