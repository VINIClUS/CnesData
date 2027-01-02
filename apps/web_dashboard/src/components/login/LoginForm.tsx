import { ArrowRight } from "lucide-react";
import { type FormEvent, useState } from "react";

import { startLogin } from "@/auth/oidc";
import { Button } from "@/components/ui/button";
import { Field } from "@/components/ui/field";
import { Input } from "@/components/ui/input";
import { login } from "@/i18n/login";

export function LoginForm() {
  const f = login.form;
  const [email, setEmail] = useState("");
  const [failed, setFailed] = useState(false);

  const onSubmit = (e: FormEvent<HTMLFormElement>) => {
    e.preventDefault();
    setFailed(false);
    const loginHint = email.trim();
    startLogin(loginHint ? { loginHint } : {}).catch(() => setFailed(true));
  };

  return (
    <form onSubmit={onSubmit} className="space-y-5" noValidate>
      <Field id="login-email" label={f.emailLabel} hint={f.emailHint}>
        {(control) => (
          <Input
            {...control}
            type="email"
            autoComplete="email"
            placeholder={f.emailPlaceholder}
            value={email}
            onChange={(e) => setEmail(e.target.value)}
          />
        )}
      </Field>
      {failed && (
        <p role="alert" className="text-sm text-nd-danger">
          {f.error}
        </p>
      )}
      <Button type="submit" className="w-full">
        <ArrowRight aria-hidden="true" className="hidden lg:block" />
        {f.submit}
      </Button>
    </form>
  );
}
