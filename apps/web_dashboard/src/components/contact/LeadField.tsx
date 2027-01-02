import type { ChangeEvent } from "react";

import { Field } from "@/components/ui/field";
import { Input } from "@/components/ui/input";
import { Textarea } from "@/components/ui/textarea";

type Props = {
  id: string;
  label: string;
  value: string;
  placeholder: string;
  onChange: (value: string) => void;
  error?: string;
  required?: boolean;
  multiline?: boolean;
  readOnly?: boolean;
  type?: string;
  autoComplete?: string;
  maxLength?: number;
};

export function LeadField({ id, label, error, multiline, type, onChange, ...rest }: Props) {
  const common = {
    ...rest,
    onChange: (e: ChangeEvent<HTMLInputElement | HTMLTextAreaElement>) => onChange(e.target.value),
  };
  return (
    <Field id={id} label={label} error={error}>
      {(control) =>
        multiline ? (
          <Textarea {...control} {...common} />
        ) : (
          <Input type={type ?? "text"} {...control} {...common} />
        )
      }
    </Field>
  );
}
