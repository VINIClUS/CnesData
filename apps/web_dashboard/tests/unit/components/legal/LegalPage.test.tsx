import { screen, within } from "@testing-library/react";
import { describe, expect, test } from "vitest";

import { renderWithRouter } from "../../helpers/renderWithRouter";

import { LegalPage } from "@/components/legal/LegalPage";
import type { LegalSection } from "@/i18n/legal";
import { PRIVACY_EMAIL, legal } from "@/i18n/legal";

describe("LegalPage", () => {
  test.each([
    ["privacidade", "Política de privacidade"],
    ["termos", "Termos de uso do site"],
    ["ajuda", "Precisa de ajuda?"],
  ] as const)("renderiza_%s_com_h1_e_secoes", async (slug, h1) => {
    const { container } = renderWithRouter(<LegalPage doc={legal[slug]} />, `/${slug}`);
    expect(await screen.findByRole("heading", { level: 1, name: h1 })).toBeInTheDocument();
    expect(container.querySelectorAll("article h2")).toHaveLength(legal[slug].sections.length);
    expect(screen.getByText(/Última atualização/)).toBeInTheDocument();
  });

  test("privacidade_lista_dados_coletados_e_uso_de_ip_em_memoria", async () => {
    renderWithRouter(<LegalPage doc={legal.privacidade} />, "/privacidade");
    await screen.findByRole("heading", { level: 1 });
    expect(screen.getByText(/Obrigatórios: nome e e-mail/)).toBeInTheDocument();
    expect(screen.getByText(/Não coletamos CPF, CNPJ/)).toBeInTheDocument();
    expect(screen.getByText(/endereço IP apenas em memória/)).toBeInTheDocument();
  });

  test("privacidade_declara_retencao_de_12_meses_e_exclusao_manual", async () => {
    renderWithRouter(<LegalPage doc={legal.privacidade} />, "/privacidade");
    await screen.findByRole("heading", { level: 1 });
    expect(screen.getByText(/12 meses após a última interação/)).toBeInTheDocument();
    expect(screen.getByText(/não existe hoje rotina automática de expurgo/)).toBeInTheDocument();
    expect(screen.getByText(/a contagem parte dessa data/)).toBeInTheDocument();
  });

  test("privacidade_identifica_o_controlador", async () => {
    renderWithRouter(<LegalPage doc={legal.privacidade} />, "/privacidade");
    await screen.findByRole("heading", { level: 1 });
    expect(
      screen.getByText(/O responsável pelo tratamento é Vinicius A\. de Santana/),
    ).toBeInTheDocument();
  });

  test("privacidade_declara_canal_formal_sem_prometer_prazo_ou_encarregado", async () => {
    renderWithRouter(<LegalPage doc={legal.privacidade} />, "/privacidade");
    await screen.findByRole("heading", { level: 1 });
    expect(screen.getAllByText(new RegExp(PRIVACY_EMAIL)).length).toBeGreaterThanOrEqual(2);
    expect(
      screen.getByText(/Canal formal de atendimento para assuntos de privacidade/),
    ).toBeInTheDocument();
    expect(screen.queryByText(/prazo de resposta/)).toBeNull();
    expect(screen.queryByText(/encarregado/)).toBeNull();
  });

  test("privacidade_nao_tem_secao_pendente", async () => {
    renderWithRouter(<LegalPage doc={legal.privacidade} />, "/privacidade");
    await screen.findByRole("heading", { level: 1 });
    expect(screen.queryByText("A definir")).toBeNull();
    const sections: readonly LegalSection[] = legal.privacidade.sections;
    expect(sections.filter((s) => s.pending)).toHaveLength(0);
  });

  test("termos_respondem_condicoes_comerciais_e_foro", async () => {
    renderWithRouter(<LegalPage doc={legal.termos} />, "/termos");
    await screen.findByRole("heading", { level: 1 });
    expect(screen.getByText(/não há cobrança, assinatura ou contratação/)).toBeInTheDocument();
    expect(screen.getByText(/regidos pela legislação brasileira/)).toBeInTheDocument();
  });

  test("nenhuma_pagina_legal_tem_secao_pendente", () => {
    for (const slug of ["privacidade", "termos", "ajuda"] as const) {
      const sections: readonly LegalSection[] = legal[slug].sections;
      expect(sections.filter((s) => s.pending)).toHaveLength(0);
    }
  });

  test("selo_de_pendencia_renderiza_quando_a_secao_pede", async () => {
    const doc = {
      ...legal.termos,
      sections: [{ title: "Seção futura", paragraphs: ["Texto."], pending: true }],
    };
    renderWithRouter(<LegalPage doc={doc} />, "/termos");
    await screen.findByRole("heading", { level: 1 });
    expect(screen.getByText("A definir")).toBeInTheDocument();
    expect(screen.getByText(legal.pendingNote)).toBeInTheDocument();
  });

  test("sumario_aponta_para_cada_secao", async () => {
    const { container } = renderWithRouter(<LegalPage doc={legal.termos} />, "/termos");
    const toc = await screen.findByRole("navigation", { name: "Nesta página" });
    const links = within(toc).getAllByRole("link");
    expect(links.map((l) => l.textContent?.slice(2))).toEqual(
      legal.termos.sections.map((s) => s.title),
    );
    for (const [i, link] of links.entries()) {
      const target = container.querySelector(link.getAttribute("href") ?? "");
      expect(target?.querySelector("h2")).toHaveTextContent(
        legal.termos.sections[i]?.title ?? "sem seção",
      );
    }
  });

  test("ajuda_traz_email_na_secao_que_o_anuncia", async () => {
    renderWithRouter(<LegalPage doc={legal.ajuda} />, "/ajuda");
    const heading = await screen.findByRole("heading", { name: "E-mail direto" });
    const section = heading.closest("section") as HTMLElement;
    expect(within(section).getByRole("link", { name: "me@vinisantana.com" })).toHaveAttribute(
      "href",
      "mailto:me@vinisantana.com",
    );
  });
});
