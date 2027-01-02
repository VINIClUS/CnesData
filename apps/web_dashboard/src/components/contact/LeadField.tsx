import type { ChangeEvent } from "react";

import { Field } from "@/components/ui/field";
import { Input } from "@/components/ui/input";
import { Textarea } from "@/components/ui/textarea";
import { contact } from "@/i18n/contact";

type Props = {
  id: string;
  label: string;
  value: string;
  onChange: (value: string) => void;
  error?: string;
  hint?: string;
  optional?: boolean;
  multiline?: boolean;
  disabled?: boolean;
  type?: string;
  maxLength?: number;
};

export function LeadField({ id, label, value, onChange, error, hint, ...opts }: Props) {
  const common = {
    value,
    disabled: opts.disabled,
    maxLength: opts.maxLength,
    onChange: (e: ChangeEvent<HTMLInputElement | HTMLTextAreaElement>) => onChange(e.target.value),
  };
  const text = (
    <>
      {label}
      {opts.optional && (
        <span className="ml-1 font-normal text-muted-foreground">{contact.form.optional}</span>
      )}
    </>
  );
  return (
    <Field id={id} label={text} hint={hint} error={error}>
      {(control) =>
        opts.multiline ? (
          <Textarea {...control} {...common} />
        ) : (
          <Input type={opts.type ?? "text"} {...control} {...common} />
        )
      }
    </Field>
  );
}
