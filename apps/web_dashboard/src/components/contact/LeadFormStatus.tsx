import { CircleAlert, Info, Mail } from "lucide-react";

import type { ApiInterest } from "./contactInterest";
import type { LeadStatus } from "./useLeadForm";

import type { LeadFailure } from "@/api/marketingLeads";
import { Button } from "@/components/ui/button";
import { contact } from "@/i18n/contact";
import { marketing } from "@/i18n/marketing";
import { cn } from "@/lib/utils";

type NoticeProps = { tone: "info" | "danger"; title: string; text: string };

function Notice({ tone, title, text }: NoticeProps) {
  const Icon = tone === "info" ? Info : CircleAlert;
  return (
    <div
      className={cn(
        "flex gap-2 rounded-md p-4",
        tone === "info" ? "bg-nd-info-bg text-nd-info" : "bg-nd-danger-bg text-nd-danger",
      )}
    >
      <Icon aria-hidden="true" className="mt-px size-[18px] shrink-0" />
      <div className="min-w-0 space-y-1">
        <p className="text-sm font-medium">{title}</p>
        <p className="text-[0.8125rem]">{text}</p>
      </div>
    </div>
  );
}

function mailHref(interest: ApiInterest) {
  const subject = encodeURIComponent(contact.mailSubject[interest]);
  return `mailto:${marketing.contactEmail}?subject=${subject}`;
}

type Props = { status: LeadStatus; failure: LeadFailure | null; interest: ApiInterest };

export function LeadFormStatus({ status, failure, interest }: Props) {
  const failed = status === "failed" && failure;
  return (
    <>
      <div role="status" className="empty:!mt-0">
        {status === "submitting" && <Notice tone="info" {...contact.status.submitting} />}
        {failed && <Notice tone="danger" {...contact.status.failed[failure]} />}
      </div>
      {failed && (
        <Button variant="secondary" asChild>
          <a href={mailHref(interest)}>
            <Mail aria-hidden="true" />
            {contact.status.sendEmail}
          </a>
        </Button>
      )}
    </>
  );
}
