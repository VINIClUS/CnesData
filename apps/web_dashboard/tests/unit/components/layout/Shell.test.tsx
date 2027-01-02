import {
  RouterProvider,
  createMemoryHistory,
  createRootRoute,
  createRouter,
} from "@tanstack/react-router";
import { render, screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { beforeEach, describe, expect, test, vi } from "vitest";

import { ApiError } from "@/api/client";
import { Shell } from "@/components/layout/Shell";
import { ThemeProvider } from "@/theme/ThemeProvider";

const mocks = vi.hoisted(() => ({
  logoutOidc: vi.fn<() => Promise<void>>(),
  useTenants: vi.fn(),
  useServingOverview: vi.fn(),
}));

const COMPETENCIA = { data: { competencia: "2026-09" }, error: null, isError: false };
const SEM_PUBLICACAO = new ApiError(503, "http 503", { detail: "active_serving_unavailable" });

vi.mock("@/api/hooks/useServingOverview", async (original) => ({
  ...(await original<object>()),
  useServingOverview: mocks.useServingOverview,
}));

vi.mock("@/api/hooks/useTenants", () => ({
  useSelectedTenant: () => {
    const tenants = mocks.useTenants() as {
      data: { tenant_id: string; municipality_name: string; role: string }[] | undefined;
    };
    return { tenants, selected: tenants.data?.[0], selectTenant: vi.fn() };
  },
}));
vi.mock("@/auth/oidc", () => ({ logout: mocks.logoutOidc, getAccessToken: vi.fn() }));
vi.mock("@/auth/useAuth", () => ({
  useAuth: () => ({
    user: { email: "gestor@example.com" },
  }),
}));

function renderShell() {
  const root = createRootRoute({ component: () => <Shell>Conteúdo</Shell> });
  const router = createRouter({
    routeTree: root,
    history: createMemoryHistory({ initialEntries: ["/"] }),
  });
  return render(
    <ThemeProvider>
      <RouterProvider router={router} />
    </ThemeProvider>,
  );
}

describe("Shell", () => {
  beforeEach(() => {
    mocks.logoutOidc.mockReset();
    mocks.logoutOidc.mockResolvedValue(undefined);
    mocks.useServingOverview.mockReturnValue(COMPETENCIA);
    mocks.useTenants.mockReturnValue({
      data: [{ tenant_id: "354130", municipality_name: "Presidente Epitácio", role: "gestor" }],
    });
  });

  test("mostra_municipio_unico_da_membership", async () => {
    renderShell();

    const header = within(await screen.findByRole("banner"));
    expect(header.getByText("Presidente Epitácio")).toBeInTheDocument();
    expect(header.queryByRole("combobox")).not.toBeInTheDocument();
    expect(screen.queryByText(/IBGE/)).not.toBeInTheDocument();
  });

  test("logout_oidc_preserva_fluxo_oidc", async () => {
    mocks.useTenants.mockReturnValue({ data: undefined });
    renderShell();

    await userEvent.click(await screen.findByRole("button", { name: "Sair" }));

    await waitFor(() => expect(mocks.logoutOidc).toHaveBeenCalledOnce());
  });

  test.each([
    ["publicada", COMPETENCIA, "set 2026"],
    ["ausente", { error: SEM_PUBLICACAO, isError: true }, "Sem publicação"],
    ["com_falha", { error: new Error("rede"), isError: true }, "Indisponível"],
    ["em_consulta", { error: null, isError: false }, "Consultando"],
  ])("topo_mostra_competencia_%s", async (_name, serving, text) => {
    mocks.useServingOverview.mockReturnValue(serving);
    renderShell();

    expect(await screen.findByText(text)).toBeInTheDocument();
  });

  test("barra_lateral_identifica_municipio_e_usuario", async () => {
    renderShell();

    const sidebar = within(await screen.findByRole("complementary", { name: "Painel municipal" }));
    expect(sidebar.getByText("354130")).toBeInTheDocument();
    expect(sidebar.getByText("gestor@example.com")).toBeInTheDocument();
    expect(sidebar.getByText("Gestão municipal")).toBeInTheDocument();
  });

  test("nao_mostra_busca_nem_notificacao", async () => {
    renderShell();

    await screen.findByRole("banner");
    expect(screen.queryByRole("searchbox")).not.toBeInTheDocument();
    expect(screen.queryByText(/buscar|notifica/i)).not.toBeInTheDocument();
  });
});
