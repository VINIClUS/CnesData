import { screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { HttpResponse, delay, http } from "msw";
import type { JsonBodyType } from "msw";
import { describe, expect, test, vi } from "vitest";

import { server } from "../../../mocks/server";
import { renderWithRouter } from "../../helpers/renderWithRouter";

import { LeadForm } from "@/components/contact/LeadForm";
import type { Interesse } from "@/components/contact/contactInterest";

vi.mock("@/auth/oidc", () => ({ getAccessToken: vi.fn().mockResolvedValue(null) }));

const _URL = "/api/v1/public/leads";
const respond = (status: number, body: JsonBodyType = { detail: "x" }) =>
  http.post(_URL, () => HttpResponse.json(body, { status }));

async function renderForm(interesse: Interesse) {
  renderWithRouter(<LeadForm interesse={interesse} />, "/contato");
  await screen.findByLabelText("Nome");
}

async function fillRequired(user: ReturnType<typeof userEvent.setup>) {
  await user.type(screen.getByLabelText("Nome"), "Pessoa de teste");
  await user.type(screen.getByLabelText("E-mail"), "pessoa@example.org");
}

describe("LeadForm", () => {
  test("exige_nome_e_email_e_foca_primeiro_erro", async () => {
    const user = userEvent.setup();
    await renderForm("contato");
    await user.click(screen.getByRole("button", { name: "Enviar mensagem" }));
    expect(screen.getByText("Informe seu nome.")).toBeInTheDocument();
    expect(screen.getByText("Informe seu e-mail.")).toBeInTheDocument();
    expect(screen.getByLabelText("Nome")).toHaveFocus();
    expect(screen.getByLabelText("Nome")).toHaveAttribute("aria-invalid", "true");
  });

  test("rejeita_email_invalido_e_limpa_erro_ao_editar", async () => {
    const user = userEvent.setup();
    await renderForm("contato");
    await user.type(screen.getByLabelText("Nome"), "Pessoa");
    await user.type(screen.getByLabelText("E-mail"), "invalido");
    await user.click(screen.getByRole("button", { name: "Enviar mensagem" }));
    expect(screen.getByText("Informe um e-mail válido.")).toBeInTheDocument();
    await user.type(screen.getByLabelText("E-mail"), "@x.org");
    expect(screen.queryByText("Informe um e-mail válido.")).toBeNull();
  });

  test("preseleciona_interesse_conforme_modo_e_permite_alterar", async () => {
    const user = userEvent.setup();
    await renderForm("piloto");
    const select = screen.getByLabelText("Interesse");
    expect(select).toHaveValue("pilot");
    await user.selectOptions(select, "contact");
    expect(select).toHaveValue("contact");
  });

  test("envia_payload_completo_e_mostra_recebido_em_202", async () => {
    const user = userEvent.setup();
    let body: unknown;
    server.use(
      http.post(_URL, async ({ request }) => {
        body = await request.json();
        return HttpResponse.json({ status: "received" }, { status: 202 });
      }),
    );
    await renderForm("acesso-antecipado");
    await fillRequired(user);
    await user.type(screen.getByLabelText(/Instituição/), "Prefeitura X");
    await user.type(screen.getByLabelText(/Função/), "Cadastradora");
    await user.type(screen.getByLabelText(/O que você gostaria/), "Conferir vínculos");
    await user.click(screen.getByRole("button", { name: "Enviar mensagem" }));
    expect(await screen.findByRole("heading", { name: "Mensagem recebida." })).toHaveFocus();
    expect(screen.getByText("Vamos responder pelo e-mail pessoa@example.org.")).toBeInTheDocument();
    expect(screen.getByText(/não cria uma conta nem aprova acesso/)).toBeInTheDocument();
    expect(screen.getByRole("link", { name: "Voltar ao início" })).toHaveAttribute("href", "/");
    expect(screen.queryByRole("button", { name: "Enviar mensagem" })).toBeNull();
    expect(body).toEqual({
      name: "Pessoa de teste",
      email: "pessoa@example.org",
      interest: "early_access",
      organization: "Prefeitura X",
      role: "Cadastradora",
      message: "Conferir vínculos",
      municipality: "",
      source_path: "/contato",
      source_cta: "acesso-antecipado",
      privacy_notice_version: "1",
      newsletter_opt_in: false,
    });
  });

  test("ignora_duplo_clique_enquanto_envia", async () => {
    const user = userEvent.setup();
    let calls = 0;
    server.use(
      http.post(_URL, async () => {
        calls += 1;
        await delay(150);
        return HttpResponse.json({ status: "received" }, { status: 202 });
      }),
    );
    await renderForm("contato");
    await fillRequired(user);
    const button = screen.getByRole("button", { name: "Enviar mensagem" });
    await user.click(button);
    expect(button).toHaveTextContent("Enviando...");
    expect(button).toHaveAttribute("aria-disabled", "true");
    expect(button).toHaveFocus();
    expect(screen.getByRole("status")).toHaveTextContent("Enviando sua mensagem");
    expect(screen.getByLabelText("Nome")).toHaveAttribute("readonly");
    await user.click(screen.getByRole("button", { name: "Enviando..." }));
    await screen.findByText("Mensagem recebida.");
    expect(calls).toBe(1);
  });

  test.each([
    [422, /Alguns campos não foram aceitos/, false],
    [429, /Muitas tentativas/, false],
    [404, /serviço está temporariamente indisponível/, true],
    [503, /serviço está temporariamente indisponível/, true],
  ])("mostra_falha_em_%i_sem_sucesso", async (status, message, retryable) => {
    const user = userEvent.setup();
    server.use(respond(status));
    await renderForm("contato");
    await fillRequired(user);
    await user.click(screen.getByRole("button", { name: "Enviar mensagem" }));
    expect(await screen.findByText(message)).toBeInTheDocument();
    expect(screen.queryByText("Mensagem recebida.")).toBeNull();
    expect(screen.queryByRole("button", { name: "Tentar novamente" }) !== null).toBe(retryable);
    expect(screen.getByRole("link", { name: "Enviar por e-mail" })).toBeInTheDocument();
  });

  test("falha_de_rede_preserva_campos_e_oferece_email", async () => {
    const user = userEvent.setup();
    server.use(http.post(_URL, () => HttpResponse.error()));
    await renderForm("piloto");
    await fillRequired(user);
    await user.click(screen.getByRole("button", { name: "Enviar mensagem" }));
    expect(await screen.findByText("Sem conexão para concluir o envio.")).toBeInTheDocument();
    expect(screen.getByRole("status")).toHaveTextContent("Seus dados foram preservados.");
    expect(screen.getByLabelText("Nome")).toHaveValue("Pessoa de teste");
    expect(screen.getByLabelText("E-mail")).toHaveValue("pessoa@example.org");
    const mail = screen.getByRole("link", { name: "Enviar por e-mail" });
    expect(mail.getAttribute("href")).toBe(
      "mailto:me@vinisantana.com?subject=Piloto%20do%20CnesData",
    );
  });

  test("tentar_novamente_reenvia_e_pode_ter_sucesso", async () => {
    const user = userEvent.setup();
    server.use(respond(503));
    await renderForm("contato");
    await fillRequired(user);
    await user.click(screen.getByRole("button", { name: "Enviar mensagem" }));
    await screen.findByRole("button", { name: "Tentar novamente" });
    server.use(respond(202, { status: "received" }));
    await user.click(screen.getByRole("button", { name: "Tentar novamente" }));
    expect(await screen.findByText("Mensagem recebida.")).toBeInTheDocument();
  });
});
