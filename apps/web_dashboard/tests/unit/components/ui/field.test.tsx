import { render, screen } from "@testing-library/react";
import { describe, expect, test } from "vitest";

import { Field } from "@/components/ui/field";
import { Input } from "@/components/ui/input";
import { Textarea } from "@/components/ui/textarea";

describe("Field", () => {
  test("liga_erro_e_ajuda_ao_campo_curto", () => {
    render(
      <Field id="email" label="E-mail" hint="Use o institucional." error="Informe um e-mail.">
        {(control) => <Input {...control} />}
      </Field>,
    );
    const input = screen.getByRole("textbox", { name: "E-mail" });
    expect(input).toBeInvalid();
    expect(input).toHaveAccessibleDescription("Informe um e-mail. Use o institucional.");
  });

  test("campo_longo_sem_erro_fica_valido_e_sem_descricao", () => {
    render(
      <Field id="nota" label="Nota">
        {(control) => <Textarea {...control} />}
      </Field>,
    );
    const textarea = screen.getByRole("textbox", { name: "Nota" });
    expect(textarea).toBeValid();
    expect(textarea).not.toHaveAttribute("aria-describedby");
  });
});
