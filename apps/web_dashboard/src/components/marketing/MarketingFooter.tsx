import { Link } from "@tanstack/react-router";

import { SocialLinks } from "./SocialLinks";

import { Logo } from "@/components/brand/Logo";
import { marketing } from "@/i18n/marketing";

const _LINK = "text-xs text-muted-foreground transition-colors hover:text-foreground";

type FooterRoute = {
  label: string;
  to: "/contato" | "/termos" | "/privacidade" | "/ajuda";
};

const _SUPPORT: FooterRoute[] = [
  { label: marketing.footer.privacidade, to: "/privacidade" },
  { label: marketing.footer.termos, to: "/termos" },
  { label: marketing.footer.ajuda, to: "/ajuda" },
];

const _COMPACT: FooterRoute[] = [
  { label: marketing.footer.ajuda, to: "/ajuda" },
  { label: marketing.footer.privacidade, to: "/privacidade" },
  { label: marketing.footer.termos, to: "/termos" },
  { label: marketing.nav.contato, to: "/contato" },
];

function FooterBrand() {
  return (
    <div className="flex items-center gap-4">
      <Logo size="sm" />
      <span className="text-xs text-muted-foreground">{marketing.footer.tagline}</span>
    </div>
  );
}

function FooterLinks({ items }: { items: readonly FooterRoute[] }) {
  return (
    <>
      {items.map((l) => (
        <Link key={l.to} to={l.to} className={_LINK}>
          {l.label}
        </Link>
      ))}
    </>
  );
}

export function MarketingFooter({ variant = "full" }: { variant?: "full" | "compact" }) {
  if (variant === "compact") {
    return (
      <footer className="dark mx-auto flex w-full max-w-[1320px] items-center justify-between px-6 py-5 text-foreground">
        <FooterBrand />
        <div className="flex items-center gap-8">
          <nav aria-label="Rodapé" className="flex items-center gap-6">
            <FooterLinks items={_COMPACT} />
          </nav>
          <SocialLinks />
        </div>
      </footer>
    );
  }
  return (
    <footer className="surface-structural">
      <div className="public-container space-y-6 py-10">
        <div className="flex flex-col justify-between gap-6 md:flex-row">
          <div className="space-y-3">
            <Logo />
            <p className="text-sm">{marketing.footer.posicionamento}</p>
            <p className="text-xs">{marketing.footer.estagio}</p>
          </div>
          <nav aria-label="Rodapé" className="flex flex-col md:flex-row md:items-start md:gap-6">
            {_SUPPORT.map((l) => (
              <Link
                key={l.to}
                to={l.to}
                className="flex min-h-11 w-fit items-center text-xs hover:underline"
              >
                {l.label}
              </Link>
            ))}
          </nav>
        </div>
        <p className="text-[0.6875rem]">{marketing.footer.nota}</p>
      </div>
    </footer>
  );
}
