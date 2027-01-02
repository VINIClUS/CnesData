import { ChevronDown, MapPin } from "lucide-react";

import { isServingUnavailable, type useServingOverview } from "@/api/hooks/useServingOverview";
import { useSelectedTenant } from "@/api/hooks/useTenants";
import { t } from "@/i18n/pt-BR";
import { formatCompetenciaCurta } from "@/lib/format";

type Serving = Pick<ReturnType<typeof useServingOverview>, "data" | "error" | "isError">;

export function MunicipalContext({ serving }: { serving: Serving }) {
  return (
    <div className="order-last flex w-full items-center gap-3 border-t px-5 lg:order-none lg:w-auto lg:border-t-0 lg:px-0">
      <MapPin aria-hidden="true" className="size-[18px] shrink-0 text-nd-muted" />
      <TenantSelector />
      <span aria-hidden="true" className="text-nd-muted">
        /
      </span>
      <Competencia serving={serving} />
    </div>
  );
}

export function Competencia({ serving }: { serving: Serving }) {
  return (
    <span className="whitespace-nowrap font-mono text-xs uppercase">
      <span className="sr-only">{t.shell.competencia} </span>
      {competenciaText(serving)}
    </span>
  );
}

function competenciaText({ data, error, isError }: Serving): string {
  if (data) return formatCompetenciaCurta(data.competencia);
  if (!isError) return t.shell.consultando;
  return isServingUnavailable(error) ? t.shell.semPublicacao : t.shell.indisponivel;
}

function TenantSelector() {
  const { tenants, selected, selectTenant } = useSelectedTenant();
  if (tenants.isError) return <span role="alert">{t.shell.erroMunicipios}</span>;
  if (!selected) return <span />;
  if ((tenants.data?.length ?? 0) <= 1) {
    return (
      <span className="flex min-h-11 min-w-0 items-center text-sm font-medium">
        {selected.municipality_name}
      </span>
    );
  }
  return (
    <span className="relative min-w-0">
      <select
        aria-label={t.shell.municipio}
        value={selected.tenant_id}
        onChange={(event) => selectTenant(event.target.value)}
        className="min-h-11 w-full cursor-pointer appearance-none truncate rounded-md bg-nd-surface pr-7 text-sm font-medium"
      >
        {tenants.data?.map((item) => (
          <option key={item.tenant_id} value={item.tenant_id}>
            {item.municipality_name}
          </option>
        ))}
      </select>
      <ChevronDown
        aria-hidden="true"
        className="pointer-events-none absolute right-1.5 top-1/2 size-3.5 -translate-y-1/2"
      />
    </span>
  );
}
