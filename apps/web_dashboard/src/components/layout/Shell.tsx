import type { ReactNode } from "react";

import { MobileMenu } from "./MobileMenu";
import { MunicipalContext } from "./MunicipalContext";
import { Sidebar } from "./Sidebar";
import { ThemeToggle } from "./ThemeToggle";

import { useServingOverview } from "@/api/hooks/useServingOverview";
import { Logo } from "@/components/brand/Logo";
import { ThemeIconButton } from "@/components/marketing/ThemeIconButton";
import { t } from "@/i18n/pt-BR";

const _MAIN_ID = "conteudo";

export function Shell({ children }: { children: ReactNode }) {
  const serving = useServingOverview();
  return (
    <div className="flex min-h-dvh">
      <a
        href={`#${_MAIN_ID}`}
        className="sr-only z-50 rounded-md bg-nd-brand text-sm text-nd-on-brand focus:not-sr-only focus:absolute focus:left-3 focus:top-3 focus:px-4 focus:py-3"
      >
        {t.shell.pular}
      </a>
      <Sidebar overview={serving.data} />
      <div className="flex min-w-0 flex-1 flex-col">
        <header className="flex flex-wrap items-center justify-between border-b bg-nd-surface pt-2 lg:min-h-[72px] lg:px-8 lg:pt-0">
          <Logo className="mb-2 ml-5 lg:hidden" />
          <MunicipalContext serving={serving} />
          <div className="mb-2 mr-3 flex items-center lg:mb-0 lg:mr-0">
            <ThemeToggle className="hidden lg:inline-flex" />
            <ThemeIconButton className="lg:hidden" />
            <MobileMenu serving={serving} />
          </div>
        </header>
        <main id={_MAIN_ID} tabIndex={-1} className="flex-1 px-5 py-7 outline-none lg:px-8">
          {children}
        </main>
      </div>
    </div>
  );
}
