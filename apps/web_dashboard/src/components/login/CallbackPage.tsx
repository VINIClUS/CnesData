import { Link, useNavigate } from "@tanstack/react-router";
import { ArrowLeft, CircleAlert, LoaderCircle } from "lucide-react";
import { type ReactNode, useEffect, useRef, useState } from "react";

import { AccessLayout } from "./AccessLayout";
import { AccessTitle } from "./AccessTitle";

import { completeLogin } from "@/auth/oidc";
import { useAuth } from "@/auth/useAuth";
import { Button } from "@/components/ui/button";
import { login } from "@/i18n/login";

export function CallbackPage() {
  const c = login.callback;
  const navigate = useNavigate();
  const { refresh } = useAuth();
  const [failed, setFailed] = useState(false);
  const started = useRef(false);

  useEffect(() => {
    // StrictMode runs effects twice and the authorization state can be consumed only once.
    if (started.current) return;
    started.current = true;
    completeLogin()
      .then(refresh)
      .then(() => navigate({ to: "/overview", replace: true }))
      .catch(() => setFailed(true));
  }, [navigate, refresh]);

  return (
    <AccessLayout centered>
      {failed ? (
        <CallbackState
          key="failed"
          icon={<CircleAlert aria-hidden="true" className="size-8 text-nd-danger" />}
          title={c.failedTitle}
          description={c.failed}
        >
          <Button asChild className="mt-6">
            <Link to="/login">
              <ArrowLeft aria-hidden="true" />
              {c.back}
            </Link>
          </Button>
        </CallbackState>
      ) : (
        <CallbackState
          key="pending"
          icon={<LoaderCircle aria-hidden="true" className="size-8 animate-spin text-nd-success" />}
          title={c.pendingTitle}
          description={c.pending}
        />
      )}
    </AccessLayout>
  );
}

type StateProps = { icon: ReactNode; title: string; description: string; children?: ReactNode };

function CallbackState({ icon, title, description, children }: StateProps) {
  return (
    <div>
      {icon}
      <AccessTitle describedBy="retorno-descricao" className="mt-6 text-[28px] leading-10">
        {title}
      </AccessTitle>
      <p id="retorno-descricao" className="mt-6 text-base leading-[22px] text-nd-muted">
        {description}
      </p>
      {children}
    </div>
  );
}
