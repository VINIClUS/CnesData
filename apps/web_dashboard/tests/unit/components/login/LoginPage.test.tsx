import { screen, waitFor } from "@testing-library/react";
import { http, HttpResponse } from "msw";
import { describe, expect, test, vi } from "vitest";

import { server } from "../../../mocks/server";
import { renderWithRouter } from "../../helpers/renderWithRouter";

import { AuthProvider } from "@/auth/AuthProvider";
import { LoginPage } from "@/components/login/LoginPage";

vi.mock("@/auth/oidc", () => ({
  startLogin: vi.fn(() => Promise.resolve()),
  getAccessToken: vi.fn(() => Promise.resolve("tok-1")),
}));

describe("LoginPage", () => {
  test("redireciona_para_overview_quando_autenticado", async () => {
    const { router } = renderWithRouter(
      <AuthProvider>
        <LoginPage />
      </AuthProvider>,
      "/login",
    );
    await waitFor(() => expect(router.state.location.pathname).toBe("/overview"));
  });

  test("renderiza_formulario_para_anonimo", async () => {
    server.use(
      http.get("/api/v1/dashboard/auth/me", () => new HttpResponse(null, { status: 401 })),
    );
    const { router } = renderWithRouter(
      <AuthProvider>
        <LoginPage />
      </AuthProvider>,
      "/login",
    );
    const title = await screen.findByRole("heading", { level: 1, name: "Acesse sua rede." });
    expect(title).toHaveFocus();
    expect(screen.getByLabelText("E-mail institucional (opcional)")).toBeInTheDocument();
    expect(screen.getByText("Dados demonstrativos")).toBeInTheDocument();
    expect(screen.getByRole("link", { name: "Ajuda" })).toHaveAttribute("href", "/ajuda");
    expect(router.state.location.pathname).toBe("/login");
  });
});
