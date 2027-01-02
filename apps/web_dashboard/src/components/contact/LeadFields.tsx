import { ChevronDown } from "lucide-react";

import { LeadField } from "./LeadField";
import { API_INTERESTS } from "./contactInterest";
import type { LeadField as LeadFieldName, LeadFieldErrors, LeadValues } from "./leadSchema";
import { LEAD_FIELD_ID } from "./useLeadForm";

import { controlClass } from "@/components/ui/input";
import { Label } from "@/components/ui/label";
import { contact } from "@/i18n/contact";
import { cn } from "@/lib/utils";

type Props = {
  values: LeadValues;
  errors: LeadFieldErrors;
  readOnly: boolean;
  setField: (field: LeadFieldName, value: string) => void;
};

const _L = contact.form.labels;
const _P = contact.form.placeholders;

type InterestProps = Pick<Props, "setField"> & { value: string; disabled: boolean };

function InterestSelect({ value, disabled, setField }: InterestProps) {
  return (
    <div className="space-y-1.5">
      <Label htmlFor={LEAD_FIELD_ID.interest}>{_L.interest}</Label>
      <div className="relative">
        <select
          id={LEAD_FIELD_ID.interest}
          value={value}
          disabled={disabled}
          className={cn(controlClass, "appearance-none pr-[40px]")}
          onChange={(e) => setField("interest", e.target.value)}
        >
          {API_INTERESTS.map((k) => (
            <option key={k} value={k}>
              {contact.form.interests[k]}
            </option>
          ))}
        </select>
        <ChevronDown
          aria-hidden="true"
          className="pointer-events-none absolute right-[14px] top-1/2 size-[18px] -translate-y-1/2 text-nd-muted"
        />
      </div>
    </div>
  );
}

export function LeadFields({ values, errors, readOnly, setField }: Props) {
  const field = (name: LeadFieldName) => ({
    id: LEAD_FIELD_ID[name],
    label: _L[name],
    value: values[name],
    error: errors[name],
    readOnly,
    onChange: (value: string) => setField(name, value),
  });
  return (
    <div className="space-y-5">
      <LeadField
        {...field("name")}
        placeholder={_P.name}
        required
        autoComplete="name"
        maxLength={120}
      />
      <LeadField
        {...field("email")}
        placeholder={_P.email}
        required
        type="email"
        autoComplete="email"
        maxLength={254}
      />
      <InterestSelect value={values.interest} disabled={readOnly} setField={setField} />
      <div className="grid gap-5 sm:grid-cols-2 sm:gap-4">
        <LeadField {...field("organization")} placeholder={_P.optional} maxLength={200} />
        <LeadField {...field("role")} placeholder={_P.optional} maxLength={120} />
      </div>
      <LeadField {...field("message")} placeholder={_P.message} multiline maxLength={2000} />
    </div>
  );
}
