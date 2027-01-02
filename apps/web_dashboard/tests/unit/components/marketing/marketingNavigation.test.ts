import { expect, test } from "vitest";

import { PUBLIC_NAV } from "@/components/marketing/marketingNavigation";

test("navegacao_publica_nao_contem_precos", () => {
  expect(PUBLIC_NAV.map((l) => l.to)).toEqual(["/recursos", "/sobre", "/contato"]);
});
