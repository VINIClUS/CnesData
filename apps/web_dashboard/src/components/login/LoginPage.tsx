import { Link, useNavigate } from "@tanstack/react-router";
import { Info } from "lucide-react";
import { useEffect } from "react";

import { AccessLayout } from "./AccessLayout";
import { AccessTitle } from "./AccessTitle";
import { LoginForm } from "./LoginForm";

import { useAuth } from "@/auth/useAuth";
import { login } from "@/i18n/login";

const _LINK_CLASS =
  "inline-flex min-h-11 min-w-11 items-center text-xs text-nd-muted underline-offset-4 hover:underline";

export function LoginPage() {
  const p = login.page;
  const { status } = useAuth();
  const navigate = useNavigate();

  useEffect(() => {
    if (status === "authenticated") {
      void navigate({ to: "/overview", replace: true });
    }
  }, [status, navigate]);

  return (
    <AccessLayout>
      <p className="text-[11px] font-medium uppercase leading-[15px] tracking-[1px] text-nd-success">
        {p.eyebrow}
      </p>
      <AccessTitle
        describedBy="login-descricao"
        className="mt-6 text-[30px] leading-[42px] lg:text-[34px] lg:leading-[48px]"
      >
        {p.title}
      </AccessTitle>
      <p id="login-descricao" className="mb-6 mt-6 text-base leading-[22px] text-nd-muted lg:mb-9">
        {p.subtitle}
      </p>
      <LoginForm />
      <div className="mt-6 flex gap-2 rounded-md bg-nd-info-bg p-4 text-nd-info lg:mt-9">
        <Info aria-hidden="true" className="size-[18px] shrink-0" />
        <div className="space-y-1">
          <p className="text-sm font-medium">{p.firstAccessTitle}</p>
          <p className="text-[13px] leading-[18px]">{p.firstAccess}</p>
        </div>
      </div>
      <nav aria-label="Apoio" className="mt-8 flex gap-6">
        <Link to="/" className={_LINK_CLASS}>
          {p.home}
        </Link>
        <Link to="/ajuda" className={_LINK_CLASS}>
          {p.help}
        </Link>
      </nav>
    </AccessLayout>
  );
}
