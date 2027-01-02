import type { ReactNode } from "react";

import { Label } from "@/components/ui/label";

type ControlProps = {
  id: string;
  "aria-invalid": true | undefined;
  "aria-describedby": string | undefined;
};

type Props = {
  id: string;
  label: ReactNode;
  hint?: string;
  error?: string;
  children: (control: ControlProps) => ReactNode;
};

export function Field({ id, label, hint, error, children }: Props) {
  const describedBy = [error && `${id}-erro`, hint && `${id}-dica`].filter(Boolean).join(" ");
  return (
    <div className="space-y-1.5">
      <Label htmlFor={id}>{label}</Label>
      {children({
        id,
        "aria-invalid": error ? true : undefined,
        "aria-describedby": describedBy || undefined,
      })}
      {error && (
        <p id={`${id}-erro`} className="text-xs text-nd-danger">
          {error}
        </p>
      )}
      {hint && (
        <p id={`${id}-dica`} className="text-xs text-nd-muted">
          {hint}
        </p>
      )}
    </div>
  );
}
