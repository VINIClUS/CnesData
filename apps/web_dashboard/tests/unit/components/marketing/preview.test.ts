import { describe, expect, test } from "vitest";

import { preview } from "@/i18n/preview";

const sum = (items: readonly { value: number }[]) => items.reduce((t, i) => t + i.value, 0);

describe("dados demonstrativos", () => {
  test("percentual_totais_e_diferencas_fecham_entre_si", () => {
    const r = preview.reconciliation;
    const [equal, different, exclusive] = r.totals.map((t) => t.value);
    expect(sum(r.segments)).toBe(sum(r.totals));
    expect(sum(r.segments.slice(2))).toBe(exclusive);
    expect(sum(r.differences)).toBe(different);
    const percent = ((equal ?? 0) / sum(r.totals)) * 100;
    expect(`${percent.toFixed(1).replace(".", ",")}%`).toBe(r.percent);
  });
});
