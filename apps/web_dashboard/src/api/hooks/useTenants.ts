import { useQuery } from "@tanstack/react-query";

import { apiFetch } from "@/api/client";
import { type Me, isAwsMe } from "@/auth/types";
import { useAuth } from "@/auth/useAuth";
import { env } from "@/lib/env";

export type Membership = { tenant_id: string; municipality_name: string; role: string };

function localMemberships(user: Me | null): Membership[] {
  if (!user || isAwsMe(user)) return [];
  return [{ tenant_id: user.tenant_id, municipality_name: user.tenant_id, role: user.role }];
}

export function useTenants() {
  const session = useAuth();
  const local = env.VITE_AUTH_MODE === "local";
  return useQuery({
    queryKey: ["tenants", session.scope],
    queryFn: ({ signal }) =>
      local
        ? Promise.resolve(localMemberships(session.user))
        : apiFetch<Membership[]>("/dashboard/memberships", {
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
