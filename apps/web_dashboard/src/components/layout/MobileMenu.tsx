import { Menu, X } from "lucide-react";
import { useId } from "react";

import { Account } from "./Account";
import { Competencia } from "./MunicipalContext";
import { NavList } from "./NavList";
import { useModalDialog } from "./useModalDialog";

import type { useServingOverview } from "@/api/hooks/useServingOverview";
import { useSelectedTenant } from "@/api/hooks/useTenants";
import { Logo } from "@/components/brand/Logo";
import { Button } from "@/components/ui/button";
import { t } from "@/i18n/pt-BR";

type Props = { serving: ReturnType<typeof useServingOverview> };

export function MobileMenu({ serving }: Props) {
  const id = useId();
  const menu = useModalDialog();
  return (
    <div className="lg:hidden">
      <Button
        type="button"
        variant="ghost"
        size="icon"
        aria-label={t.shell.abrirMenu}
        aria-haspopup="dialog"
        aria-expanded={menu.open}
        aria-controls={id}
        onClick={menu.show}
      >
        <Menu aria-hidden="true" />
      </Button>
      <dialog
        ref={menu.ref}
        id={id}
        aria-label={t.shell.menu}
        className="m-0 h-dvh max-h-none w-[min(328px,85vw)] max-w-none bg-nd-surface p-0 text-nd-text backdrop:bg-black/50"
      >
        {menu.open && <MenuPanel serving={serving} close={menu.close} />}
      </dialog>
    </div>
  );
}

function MenuPanel({ serving, close }: Props & { close: () => void }) {
  const { selected } = useSelectedTenant();
  return (
    <div className="flex min-h-full flex-col gap-6 p-6">
      <div className="flex items-center justify-between">
        <Logo />
        <Button
          type="button"
          variant="ghost"
          size="icon"
          aria-label={t.shell.fecharMenu}
          onClick={close}
        >
          <X aria-hidden="true" />
        </Button>
      </div>
      <div className="space-y-3 border-b pb-6">
        <p className="text-sm font-medium">{selected?.municipality_name}</p>
        <Competencia serving={serving} />
      </div>
      <NavList surface="panel" overview={serving.data} onNavigate={close} />
      <div className="mt-auto">
        <Account />
      </div>
    </div>
  );
}
