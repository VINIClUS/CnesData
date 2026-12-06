import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { renderHook, waitFor } from "@testing-library/react";
import { http, HttpResponse } from "msw";
import type { ReactNode } from "react";
import { afterEach, describe, expect, test, vi } from "vitest";

import { server } from "../../../mocks/server";
import { AwsSession, LocalSession } from "../../helpers/sessions";

import { useTenants } from "@/api/hooks/useTenants";
import { env } from "@/lib/env";

vi.mock("@/auth/oidc", () => ({ getAccessToken: vi.fn().mockResolvedValue("tok") }));

const AUTH_MODE = env.VITE_AUTH_MODE;
const MEMBERSHIP = {
  tenant_id: "354130",
  municipality_name: "Presidente Epitácio",
  role: "gestor",
};

function wrapper(Session: ({ children }: { children: ReactNode }) => ReactNode) {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  return function Wrapper({ children }: { children: ReactNode }) {
    return (
      <QueryClientProvider client={client}>
        <Session>{children}</Session>
      </QueryClientProvider>
    );
  };
}

afterEach(() => {
  env.VITE_AUTH_MODE = AUTH_MODE;
});

describe("useTenants", () => {
  test("perfil_oidc_le_tenants_das_memberships", async () => {
    const bearers: (string | null)[] = [];
    server.use(
      http.get("/api/v1/dashboard/memberships", ({ request }) => {
        bearers.push(request.headers.get("authorization"));
        return HttpResponse.json([MEMBERSHIP]);
      }),
    );
    const { result } = renderHook(() => useTenants(), { wrapper: wrapper(AwsSession) });
    await waitFor(() => expect(result.current.data).toEqual([MEMBERSHIP]));
    expect(bearers).toEqual(["Bearer tok"]);
  });

  test("perfil_local_usa_tenant_do_principal_sem_chamar_memberships", async () => {
    env.VITE_AUTH_MODE = "local";
    const calls: string[] = [];
    server.use(
      http.get("/api/v1/dashboard/memberships", ({ request }) => {
        calls.push(request.url);
        return HttpResponse.json([]);
      }),
    );
    const { result } = renderHook(() => useTenants(), { wrapper: wrapper(LocalSession) });
    await waitFor(() =>
      expect(result.current.data).toEqual([
        { tenant_id: "354130", municipality_name: "354130", role: "gestor" },
      ]),
    );
    expect(calls).toEqual([]);
  });
});
