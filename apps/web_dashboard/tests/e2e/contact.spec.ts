import type { Page } from "@playwright/test";

import { expect, test } from "./fixtures/publicSite";

import type { components } from "@/api/generated";

type LeadPayload = components["schemas"]["LeadCreate"];

const RECEIVED: components["schemas"]["LeadReceived"] = { status: "received" };
const LEADS = "**/api/v1/public/leads";
const MESSAGE = "Comparar a base local com a nacional.";

async function fillAndSend(page: Page) {
  await page.getByLabel("Nome").fill("Pessoa de teste");
  await page.getByLabel("E-mail", { exact: true }).fill("pessoa@example.org");
  await page.getByLabel("O que você gostaria de resolver?").fill(MESSAGE);
  await page.getByRole("button", { name: "Enviar mensagem" }).click();
}

async function expectPreserved(page: Page) {
  await expect(page.getByRole("heading", { name: "Mensagem recebida." })).toHaveCount(0);
  await expect(page.getByLabel("Nome")).toHaveValue("Pessoa de teste");
  await expect(page.getByLabel("E-mail", { exact: true })).toHaveValue("pessoa@example.org");
  await expect(page.getByLabel("O que você gostaria de resolver?")).toHaveValue(MESSAGE);
  await expect(page.getByRole("link", { name: "Enviar por e-mail" })).toHaveAttribute(
    "href",
    "mailto:me@vinisantana.com?subject=Piloto%20do%20CnesData",
  );
}

for (const [query, value] of [
  ["?interesse=acesso-antecipado", "early_access"],
  ["?interesse=piloto", "pilot"],
  ["?interesse=xyz", "contact"],
  ["", "contact"],
] as const) {
  test(`assunto_inicial_de_${query || "sem_interesse"}`, async ({ page }) => {
    await page.goto(`/contato${query}`);
    await expect(page.getByLabel("Interesse")).toHaveValue(value);
  });
}

test("campos_invalidos_mostram_erro_e_focam_o_primeiro_sem_enviar", async ({ page }) => {
  await page.setViewportSize({ width: 360, height: 740 });
  let calls = 0;
  await page.route(LEADS, (r) => {
    calls += 1;
    return r.abort();
  });
  await page.goto("/contato");
  await page.getByLabel("E-mail", { exact: true }).fill("marina@");
  await page.getByRole("button", { name: "Enviar mensagem" }).click();
  await expect(page.getByLabel("Nome")).toBeFocused();
  await expect(page.getByLabel("Nome")).toHaveAccessibleDescription("Informe seu nome.");
  await expect(page.getByLabel("E-mail", { exact: true })).toHaveAccessibleDescription(
    "Informe um e-mail válido.",
  );
  const overflow = await page.evaluate(
    () => document.documentElement.scrollWidth - document.documentElement.clientWidth,
  );
  expect(overflow).toBe(0);
  expect(calls).toBe(0);
});

test("envio_aceito_so_confirma_depois_da_resposta", async ({ page }) => {
  let release = () => {};
  const held = new Promise<void>((resolve) => (release = resolve));
  let payload: LeadPayload | undefined;
  await page.route(LEADS, async (r) => {
    payload = r.request().postDataJSON() as LeadPayload;
    await held;
    await r.fulfill({ status: 202, json: RECEIVED });
  });
  await page.goto("/contato?interesse=piloto");
  await fillAndSend(page);
  await expect(page.getByRole("status")).toContainText("Enviando sua mensagem");
  await expect(page.getByRole("button", { name: "Enviando..." })).toBeFocused();
  await expect(page.getByRole("heading", { name: "Mensagem recebida." })).toHaveCount(0);
  release();
  await expect(page.getByRole("heading", { name: "Mensagem recebida." })).toBeFocused();
  await expect(page.getByText("Vamos responder pelo e-mail pessoa@example.org.")).toBeVisible();
  expect(payload).toMatchObject({ interest: "pilot", source_cta: "piloto", message: MESSAGE });
  await page.getByRole("link", { name: "Voltar ao início" }).click();
  await expect(page).toHaveURL(/\/$/);
});

test("limite_de_tentativas_orienta_a_aguardar_sem_botao_de_repetir", async ({ page }) => {
  await page.route(LEADS, (r) => r.fulfill({ status: 429, json: { detail: "rate_limited" } }));
  await page.goto("/contato?interesse=piloto");
  await fillAndSend(page);
  await expect(page.getByRole("status")).toContainText("Muitas tentativas");
  await expect(page.getByRole("button", { name: "Tentar novamente" })).toHaveCount(0);
  await expectPreserved(page);
});

for (const [name, message, fail] of [
  ["servico_indisponivel", "O serviço está temporariamente indisponível.", 503],
  ["rede_caida", "Sem conexão para concluir o envio.", null],
] as const) {
  test(`${name}_preserva_dados_e_tentar_novamente_conclui`, async ({ page }) => {
    await page.route(LEADS, (r) =>
      fail ? r.fulfill({ status: fail, json: { detail: "x" } }) : r.abort("internetdisconnected"),
    );
    await page.goto("/contato?interesse=piloto");
    await fillAndSend(page);
    await expect(page.getByRole("status")).toContainText(message);
    await expectPreserved(page);
    await page.unroute(LEADS);
    await page.route(LEADS, (r) => r.fulfill({ status: 202, json: RECEIVED }));
    await page.getByRole("button", { name: "Tentar novamente" }).click();
    await expect(page.getByRole("heading", { name: "Mensagem recebida." })).toBeVisible();
  });
}
