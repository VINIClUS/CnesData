import { screen, waitFor } from "@testing-library/react";
import { StrictMode } from "react";
import { beforeEach, describe, expect, test, vi } from "vitest";

import { renderWithRouter } from "../../helpers/renderWithRouter";

import { AuthContext, type AuthContextValue } from "@/auth/AuthProvider";
import { CallbackPage } from "@/components/login/CallbackPage";

const completeLogin = vi.hoisted(() => vi.fn<() => Promise<void>>());
vi.mock("@/auth/oidc", () => ({ completeLogin, getAccessToken: vi.fn() }));

const refresh = vi.fn(() => Promise.resolve());
const AUTH: AuthContextValue = {
  status: "anonymous",
  user: null,
  refresh,
  scope: [],
  accessToken: null,
  selectedTenantId: null,
  selectTenant: vi.fn(),
};

function renderCallback() {
  return renderWithRouter(
    <StrictMode>
      <AuthContext.Provider value={AUTH}>
        <CallbackPage />
      </AuthContext.Provider>
    </StrictMode>,
    "/auth/callback",
  );
}

describe("CallbackPage", () => {
  beforeEach(() => {
    completeLogin.mockReset();
    refresh.mockClear();
  });

  test("mostra_conclusao_enquanto_o_retorno_e_processado", async () => {
    completeLogin.mockReturnValue(new Promise(() => undefined));
    renderCallback();
    expect(await screen.findByRole("heading", { name: "Concluindo seu acesso." })).toHaveFocus();
    expect(screen.queryByRole("link", { name: "Voltar para entrar" })).not.toBeInTheDocument();
  });

  test("consome_o_retorno_uma_vez_e_abre_o_painel", async () => {
    completeLogin.mockResolvedValueOnce(undefined).mockRejectedValue(new Error("state consumed"));
    const { router } = renderCallback();
    await waitFor(() => expect(router.state.location.pathname).toBe("/overview"));
    expect(completeLogin).toHaveBeenCalledTimes(1);
    expect(refresh).toHaveBeenCalledTimes(1);
  });

  test("falha_oferece_voltar_sem_expor_o_detalhe", async () => {
    completeLogin.mockRejectedValue(new Error("No matching state found in storage"));
    const { container } = renderCallback();
    const title = await screen.findByRole("heading", {
      name: "Não foi possível concluir o acesso.",
    });
    expect(title).toHaveFocus();
    expect(title).toHaveAccessibleDescription(
      "A autenticação foi interrompida. Entre novamente para continuar.",
    );
    expect(screen.getByRole("link", { name: "Voltar para entrar" })).toHaveAttribute(
      "href",
      "/login",
    );
    expect(container).not.toHaveTextContent("state");
    expect(refresh).not.toHaveBeenCalled();
  });
});
