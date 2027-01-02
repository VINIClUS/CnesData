import { LogOut } from "lucide-react";

import { useSelectedTenant } from "@/api/hooks/useTenants";
import { logout } from "@/auth/oidc";
import { useAuth } from "@/auth/useAuth";
import { t } from "@/i18n/pt-BR";

const _ROLES: Record<string, string> = { gestor: "Gestão municipal" };

function initials(name: string): string {
  const words = name.split(/[\s@.]+/).filter(Boolean);
  return words
    .slice(0, 2)
    .map((word) => word[0]?.toUpperCase())
    .join("");
}

export function Account() {
  const { user } = useAuth();
  const { selected } = useSelectedTenant();
  const name = user?.display_name ?? user?.email ?? "";
  const role = selected && (_ROLES[selected.role] ?? selected.role);
  return (
    <div className="flex items-center gap-2.5">
      <span
        aria-hidden="true"
        className="flex size-8 shrink-0 items-center justify-center rounded-full bg-nd-structural text-[11px] font-semibold text-nd-on-structural ring-1 ring-nd-on-structural/40"
      >
        {initials(name)}
      </span>
      <div className="min-w-0 flex-1">
        <p className="truncate text-xs font-medium" title={name}>
          {name}
        </p>
        {role && <p className="truncate text-[11px] opacity-80">{role}</p>}
      </div>
      <button
        type="button"
        aria-label={t.nav.sair}
        title={t.nav.sair}
        onClick={() => void logout()}
        className="flex size-11 shrink-0 items-center justify-center rounded-md hover:bg-nd-control/20"
      >
        <LogOut aria-hidden="true" className="size-4" />
      </button>
    </div>
  );
}
