import { Link } from "@tanstack/react-router";
import { ArrowLeft, CircleCheck } from "lucide-react";
import { useEffect, useRef } from "react";

import { Button } from "@/components/ui/button";
import { contact } from "@/i18n/contact";

export function LeadReceived({ email }: { email: string }) {
  const title = useRef<HTMLHeadingElement>(null);
  useEffect(() => title.current?.focus(), []);
  const r = contact.status.received;
  return (
    <div className="space-y-5">
      <CircleCheck aria-hidden="true" className="size-10 text-nd-success" />
      <h2
        ref={title}
        tabIndex={-1}
        className="text-[1.75rem] font-semibold leading-[1.4] tracking-[-0.6px] outline-none"
      >
        {r.title}
      </h2>
      <p className="break-words text-base text-nd-muted">
        {r.reply} {email}.
      </p>
      <p className="text-sm text-nd-muted">{r.text}</p>
      <Button asChild>
        <Link to="/">
          <ArrowLeft aria-hidden="true" />
          {r.back}
        </Link>
      </Button>
    </div>
  );
}
