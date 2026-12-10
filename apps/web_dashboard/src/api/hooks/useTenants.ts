import { useQuery } from "@tanstack/react-query";

import { apiFetch } from "@/api/client";
import { useAuth } from "@/auth/useAuth";

export type Membership = { tenant_id: string; municipality_name: string; role: string };

export function useTenants() {
  const session = useAuth();
  return useQuery({
    queryKey: ["tenants", session.scope],
    queryFn: ({ signal }) =>
      apiFetch<Membership[]>("/dashboard/memberships", {
        signal,
        accessToken: session.accessToken,
      }),
    enabled: session.status === "authenticated",
    staleTime: 5 * 60_000,
  });
}

export function useSelectedTenant() {
  const session = useAuth();
  const tenants = useTenants();
  const selected =
    tenants.data?.find((tenant) => tenant.tenant_id === session.selectedTenantId) ??
    tenants.data?.[0];
  const selectTenant = (id: string) => {
    if (tenants.data?.some((tenant) => tenant.tenant_id === id)) session.selectTenant(id);
  };
  return { tenants, selected, selectTenant };
}
