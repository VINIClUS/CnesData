import { createFileRoute } from "@tanstack/react-router";
import { useEffect } from "react";

import { useTenants } from "@/api/hooks/useTenants";
import { Button } from "@/components/ui/button";

export const Route = createFileRoute("/access-pending")({
  component: AccessPendingPage,
});

function AccessPendingPage() {
  const memberships = useTenants();
  useEffect(() => {
    if (memberships.data?.length) window.location.href = "/overview";
  }, [memberships.data]);
  return (
    <main className="mx-auto max-w-2xl p-8">
      <h1 className="mb-2 text-2xl font-semibold">Acesso pendente</h1>
      <p>Peça ao administrador acesso ao seu município.</p>
      {memberships.isError && <p role="alert">Não foi possível consultar os municípios.</p>}
      <Button type="button" className="mt-4" onClick={() => void memberships.refetch()}>
        Verificar acesso
      </Button>
    </main>
  );
}
