import { render, screen, within } from "@testing-library/react";
import { describe, expect, test } from "vitest";

import { Badge } from "@/components/ui/badge";
import { HorizontalBars, SegmentedBar } from "@/components/ui/bars";
import { Card, CardTitle } from "@/components/ui/card";
import { type Column, DataTable } from "@/components/ui/data-table";
import { Metric } from "@/components/ui/metric";

type Unit = { cnes: string; name: string; total: number };
const UNITS: Unit[] = [
  { cnes: "0000001", name: "UBS Teste", total: 12 },
  { cnes: "0000002", name: "Centro Teste", total: 7 },
];
const COLUMNS: Column<Unit>[] = [
  { key: "name", header: "Estabelecimento", cell: (unit) => unit.name },
  { key: "total", header: "Vínculos", cell: (unit) => unit.total, numeric: true },
];

describe("exibição de dados", () => {
  test("tabela_expoe_legenda_colunas_e_linhas", () => {
    render(<DataTable caption="Rede" columns={COLUMNS} rows={UNITS} rowKey={(u) => u.cnes} />);
    const table = screen.getByRole("table", { name: "Rede" });
    expect(
      within(table)
        .getAllByRole("columnheader")
        .map((th) => th.textContent),
    ).toEqual(["Estabelecimento", "Vínculos"]);
    const [, first] = within(table).getAllByRole("row");
    expect(within(first!).getByRole("cell", { name: "UBS Teste" })).toBeInTheDocument();
    expect(within(first!).getByRole("cell", { name: "12" })).toBeInTheDocument();
  });

  test("barra_segmentada_mostra_rotulo_e_valor_inclusive_zero", () => {
    render(
      <SegmentedBar
        segments={[
          { label: "Correspondências", value: 1568, tone: "teal" },
          { label: "Só no nacional", value: 0, tone: "national" },
        ]}
      />,
    );
    expect(screen.getByText("Correspondências").nextSibling).toHaveTextContent("1.568");
    expect(screen.getByText("Só no nacional").nextSibling).toHaveTextContent("0");
  });

  test("barra_segmentada_divide_a_largura_na_proporcao_dos_valores", () => {
    const { container } = render(
      <SegmentedBar
        segments={[
          { label: "Correspondências", value: 75, tone: "teal" },
          { label: "Diferenças", value: 25, tone: "copper" },
          { label: "Só no nacional", value: 0, tone: "national" },
        ]}
      />,
    );
    const bars = [...container.querySelectorAll<HTMLElement>("[style]")];
    expect(bars.map((bar) => bar.style.flexGrow)).toEqual(["75", "25"]);
    expect(bars.every((bar) => parseFloat(bar.style.flexBasis) === 0)).toBe(true);
  });

  test("barra_horizontal_usa_o_maior_valor_como_escala", () => {
    const { container } = render(
      <HorizontalBars
        items={[
          { label: "Carga horária", value: 20, tone: "copper" },
          { label: "Ocupação", value: 5, tone: "copper" },
        ]}
      />,
    );
    const widths = [...container.querySelectorAll<HTMLElement>("[style]")].map(
      (bar) => bar.style.width,
    );
    expect(widths).toEqual(["100%", "25%"]);
  });

  test("barra_horizontal_sem_valores_fica_vazia", () => {
    const { container } = render(
      <HorizontalBars items={[{ label: "Ocupação", value: 0, tone: "teal" }]} />,
    );
    expect(container.querySelector<HTMLElement>("[style]")?.style.width).toBe("0%");
  });

  test("cartao_metrica_e_etiqueta_escrevem_o_estado", () => {
    render(
      <Card aria-label="Resumo">
        <CardTitle>Fontes</CardTitle>
        <Badge variant="warning">Aguardando</Badge>
        <dl>
          <Metric label="A conferir" value="92" context="42 diferenças" tone="danger" />
        </dl>
      </Card>,
    );
    const card = within(screen.getByRole("region", { name: "Resumo" }));
    expect(card.getByRole("heading", { name: "Fontes" })).toBeInTheDocument();
    expect(card.getByText("Aguardando")).toBeInTheDocument();
    expect(card.getByText("A conferir").nextSibling).toHaveTextContent("92");
  });
});
