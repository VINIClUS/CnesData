import { spawnSync } from "node:child_process";
import { randomBytes } from "node:crypto";
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";

import { afterEach, beforeEach, describe, expect, test } from "vitest";

const ENTRY = "index-AAAAAAAA.js";
const HOME_ROUTE = "index-BBBBBBBB.js";
const HTML = `<script src="/theme-init.js"></script>
<script type="module" crossorigin src="/assets/${ENTRY}"></script>`;

let dist: string;

beforeEach(() => {
  dist = mkdtempSync(join(tmpdir(), "bundle-check-"));
  mkdirSync(join(dist, "assets"));
});
afterEach(() => rmSync(dist, { recursive: true }));

function check(html: string, sizesKb: Record<string, number>) {
  writeFileSync(join(dist, "index.html"), html);
  for (const [name, kb] of Object.entries(sizesKb)) {
    writeFileSync(join(dist, "assets", name), randomBytes(kb * 1024));
  }
  return spawnSync("bun", ["scripts/bundle-check.ts", dist], { encoding: "utf8" });
}

describe("bundle-check", () => {
  test("entrada_do_index_html_tem_orcamento_de_200_kb", () => {
    expect(check(HTML, { [ENTRY]: 150, [HOME_ROUTE]: 10 }).status).toBe(0);
    expect(check(HTML, { [ENTRY]: 210 }).status).toBe(1);
  });

  test("rota_inicial_com_prefixo_index_tem_orcamento_de_100_kb", () => {
    const result = check(HTML, { [ENTRY]: 10, [HOME_ROUTE]: 150 });
    expect(result.status).toBe(1);
    expect(result.stdout).toMatch(/FAIL route .*index-BBBBBBBB\.js/);
  });

  test("recusa_dist_sem_script_de_entrada", () => {
    const result = check("<html></html>", { [ENTRY]: 10 });
    expect(result.status).toBe(1);
    expect(result.stderr).toContain("entry_script=missing");
  });
});
