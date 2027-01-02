import { Link } from "@tanstack/react-router";
import { ArrowRight, LoaderCircle } from "lucide-react";
import type { FormEvent } from "react";

import { LeadFields } from "./LeadFields";
import { LeadFormStatus } from "./LeadFormStatus";
import { LeadReceived } from "./LeadReceived";
import type { Interesse } from "./contactInterest";
import type { LeadStatus } from "./useLeadForm";
import { useLeadForm } from "./useLeadForm";

import type { LeadFailure } from "@/api/marketingLeads";
import { RETRYABLE_FAILURES } from "@/api/marketingLeads";
import { Button } from "@/components/ui/button";
import { contact } from "@/i18n/contact";

const _F = contact.form;

type SubmitProps = { status: LeadStatus; failure: LeadFailure | null };

function SubmitButton({ status, failure }: SubmitProps) {
  const submitting = status === "submitting";
  const retry = failure !== null && RETRYABLE_FAILURES.includes(failure);
  const Icon = submitting ? LoaderCircle : ArrowRight;
  return (
    <Button type="submit" aria-disabled={submitting} className="w-full px-[16px] sm:w-fit">
      <Icon aria-hidden="true" className={submitting ? "animate-spin" : undefined} />
      {submitting && _F.submitting}
      {!submitting && (retry ? contact.status.retry : _F.submit)}
    </Button>
  );
}

export function LeadForm({ interesse }: { interesse: Interesse }) {
  const { values, errors, status, failure, setField, submit } = useLeadForm(interesse);
  if (status === "received") return <LeadReceived email={values.email.trim()} />;
  const onSubmit = (e: FormEvent<HTMLFormElement>) => {
    e.preventDefault();
    void submit();
  };
  return (
    <form noValidate onSubmit={onSubmit} className="space-y-5">
      <h2 className="text-[1.375rem] font-semibold leading-[1.4] tracking-[-0.6px]">{_F.title}</h2>
      <LeadFields
        values={values}
        errors={errors}
        readOnly={status === "submitting"}
        setField={setField}
      />
      <p className="text-xs text-nd-muted">
        {_F.privacy}{" "}
        <Link to="/privacidade" className="underline underline-offset-2 hover:text-nd-text">
          {_F.privacyLink}
        </Link>
        .
      </p>
      <SubmitButton status={status} failure={failure} />
      <p className="text-[0.6875rem] text-nd-muted">{_F.note}</p>
      <LeadFormStatus status={status} failure={failure} interest={values.interest} />
    </form>
  );
}
