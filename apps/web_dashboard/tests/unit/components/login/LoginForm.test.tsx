import { render, screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { beforeEach, describe, expect, test, vi } from "vitest";

import { LoginForm } from "@/components/login/LoginForm";

const startLogin = vi.hoisted(() => vi.fn<() => Promise<void>>());
vi.mock("@/auth/oidc", () => ({ startLogin }));

const EMAIL = "E-mail institucional (opcional)";
const SUBMIT = { name: "Continuar com minha organização" };

describe("LoginForm", () => {
  beforeEach(() => {
    startLogin.mockReset();
    startLogin.mockResolvedValue(undefined);
  });

  test("envia_email_sem_espacos_como_login_hint", async () => {
    render(<LoginForm />);
    await userEvent.type(screen.getByLabelText(EMAIL), " g@m.gov.br ");
    await userEvent.click(screen.getByRole("button", SUBMIT));
    expect(startLogin).toHaveBeenCalledWith({ loginHint: "g@m.gov.br" });
  });

  test("inicia_login_sem_hint_quando_email_vazio", async () => {
    render(<LoginForm />);
    await userEvent.click(screen.getByRole("button", SUBMIT));
    expect(startLogin).toHaveBeenCalledWith({});
  });

  test("nao_oferece_campo_de_senha", () => {
    const { container } = render(<LoginForm />);
    expect(container.querySelectorAll("input")).toHaveLength(1);
    expect(container.querySelector('input[type="password"]')).toBeNull();
  });

  test("mostra_alerta_sem_detalhe_e_limpa_na_nova_tentativa", async () => {
    startLogin.mockRejectedValueOnce(new Error("OIDC env not configured"));
    render(<LoginForm />);
    await userEvent.click(screen.getByRole("button", SUBMIT));
    const alert = await screen.findByRole("alert");
    expect(alert).toHaveTextContent("Não foi possível iniciar o login. Tente novamente.");
    expect(alert).not.toHaveTextContent("OIDC");
    await userEvent.click(screen.getByRole("button", SUBMIT));
    expect(screen.queryByRole("alert")).not.toBeInTheDocument();
  });
});
