import { Account } from "./Account";
import { NavList } from "./NavList";

import type { ServingOverview } from "@/api/hooks/useServingOverview";
import { useSelectedTenant } from "@/api/hooks/useTenants";
import { Logo } from "@/components/brand/Logo";
import { t } from "@/i18n/pt-BR";

export function Sidebar({ overview }: { overview?: ServingOverview }) {
  const { selected } = useSelectedTenant();
  return (
    <aside
      aria-label={t.shell.sidebar}
      className="surface-structural sticky top-0 hidden h-dvh w-56 shrink-0 flex-col gap-7 overflow-y-auto px-5 py-7 lg:flex"
    >
      <Logo />
      {selected && (
        <div className="space-y-1.5 rounded-md bg-nd-on-structural/5 px-3 py-3.5">
          <p className="font-mono text-[10px] uppercase tracking-widest opacity-80">
            {t.shell.espaco}
          </p>
          <p className="text-[13px] font-medium">{selected.municipality_name}</p>
          <p className="font-mono text-[11px] opacity-80">{selected.tenant_id}</p>
        </div>
      )}
      <NavList surface="sidebar" overview={overview} />
      <div className="mt-auto border-t border-nd-on-structural/25 pt-5">
        <Account />
      </div>
    </aside>
  );
}
