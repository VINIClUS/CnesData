import { render, screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { describe, expect, test, vi } from "vitest";

import { Button } from "@/components/ui/button";
import { Pagination } from "@/components/ui/pagination";
import { StatePanel } from "@/components/ui/state-panel";

describe("Pagination", () => {
  test("mostra_intervalo_e_pede_a_proxima_pagina", async () => {
    const onPageChange = vi.fn();
    render(<Pagination page={1} pageSize={8} total={42} onPageChange={onPageChange} />);
    expect(screen.getByText("1–8 de 42 registros")).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Anterior" })).toHaveAttribute(
      "aria-disabled",
      "true",
    );
    await userEvent.click(screen.getByRole("button", { name: "Próxima" }));
    expect(onPageChange).toHaveBeenCalledWith(2);
  });

  test("ultima_pagina_parcial_bloqueia_avanco_e_volta", async () => {
    const onPageChange = vi.fn();
    render(<Pagination page={6} pageSize={8} total={42} onPageChange={onPageChange} />);
    expect(screen.getByText("41–42 de 42 registros")).toBeInTheDocument();
    const next = screen.getByRole("button", { name: "Próxima" });
    expect(next).toHaveAttribute("aria-disabled", "true");
    await userEvent.click(next);
    expect(next).toHaveFocus();
    expect(onPageChange).not.toHaveBeenCalled();
    await userEvent.click(screen.getByRole("button", { name: "Anterior" }));
    expect(onPageChange).toHaveBeenCalledWith(5);
  });

  test("lista_vazia_mostra_zero_e_bloqueia_os_dois_lados", () => {
    render(<Pagination page={1} pageSize={8} total={0} onPageChange={vi.fn()} />);
    expect(screen.getByText("0–0 de 0 registros")).toBeInTheDocument();
    for (const button of screen.getAllByRole("button")) {
      expect(button).toHaveAttribute("aria-disabled", "true");
    }
  });
});

describe("StatePanel", () => {
  test("falha_e_anunciada_e_oferece_nova_tentativa", async () => {
    const retry = vi.fn();
    render(
      <StatePanel
        kind="error"
        title="Não foi possível consultar os dados."
        action={<Button onClick={retry}>Consultar novamente</Button>}
      />,
    );
    expect(screen.getByRole("alert")).toHaveTextContent("Não foi possível consultar os dados.");
    await userEvent.click(screen.getByRole("button", { name: "Consultar novamente" }));
    expect(retry).toHaveBeenCalledOnce();
  });

  test.each(["loading", "empty"] as const)("estado_%s_e_informativo", (kind) => {
    render(<StatePanel kind={kind} title="Preparando" description="Aguarde a consulta." />);
    expect(screen.getByRole("status")).toHaveTextContent("PreparandoAguarde a consulta.");
    expect(screen.queryByRole("alert")).not.toBeInTheDocument();
  });
});
