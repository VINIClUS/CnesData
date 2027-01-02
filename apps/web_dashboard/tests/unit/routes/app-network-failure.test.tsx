import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { RouterProvider, createMemoryHistory, createRouter } from "@tanstack/react-router";
import { render, screen, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { http, HttpResponse } from "msw";
import { beforeEach, describe, expect, test, vi } from "vitest";

import { server } from "../../mocks/server";

import { AuthProvider } from "@/auth/AuthProvider";
import { RouteError } from "@/components/layout/RouteError";
import { env } from "@/lib/env";
import { routeTree } from "@/routeTree.gen";
import { ThemeProvider } from "@/theme/ThemeProvider";

vi.mock("@/auth/oidc", () => ({
  getAccessToken: vi.fn().mockResolvedValue("test-token"),
  logout: vi.fn(),
}));

const ME_URL = "/api/v1/dashboard/auth/me";
const ME = { subject: "s", issuer: "https://idp.test", email: "g@example.test", display_name: "G" };
const MEMBERSHIPS = [
  { tenant_id: "354130", municipality_name: "Presidente Epitácio", role: "gestor" },
];

function open(path: string) {
  const router = createRouter({
    routeTree,
    history: createMemoryHistory({ initialEntries: [path] }),
    defaultErrorComponent: RouteError,
  });
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  render(
    <ThemeProvider>
      <QueryClientProvider client={client}>
        <AuthProvider>
          <RouterProvider router={router} />
        </AuthProvider>
      </QueryClientProvider>
    </ThemeProvider>,
  );
}

beforeEach(() => {
  env.VITE_RUNTIME_POLICY = "production";
  server.use(
    http.get(ME_URL, () => HttpResponse.json(ME)),
    http.get("/api/v1/dashboard/memberships", () => HttpResponse.json(MEMBERSHIPS)),
    http.get("/api/v1/dashboard/serving/cnes/overview", () =>
      HttpResponse.json({ detail: "active_serving_unavailable" }, { status: 503 }),
    ),
  );
});

describe("falha de rede na verificação de acesso", () => {
  test("sessao_aberta_mantem_o_shell_e_se_recupera_sem_recarregar", async () => {
    open("/overview");
    await screen.findByRole("heading", { name: "Visão geral" });
    server.use(http.get(ME_URL, () => HttpResponse.error()));
    await userEvent.click(screen.getByRole("link", { name: "Ativar agente" }));

    const main = within(screen.getByRole("main"));
    expect(await main.findByRole("alert")).toHaveTextContent("Não foi possível abrir esta página.");

    server.use(http.get(ME_URL, () => HttpResponse.json(ME)));
    await userEvent.click(screen.getByRole("link", { name: "Panorama" }));
    expect(await screen.findByRole("heading", { name: "Visão geral" })).toBeInTheDocument();
  });

  test("sem_sessao_confirmada_mostra_o_aviso_sem_o_shell", async () => {
    server.use(http.get(ME_URL, () => HttpResponse.error()));
    open("/overview");
    expect(await screen.findByRole("alert")).toBeInTheDocument();
    expect(screen.queryByRole("navigation")).not.toBeInTheDocument();
  });
});
