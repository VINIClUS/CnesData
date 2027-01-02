import { readFileSync } from "node:fs";

import { describe, expect, test } from "vitest";

const css = readFileSync("src/styles.css", "utf8");
const [light = "", dark = ""] = css.split(".dark {");

type Tokens = Record<string, [number, number, number]>;

function tokens(block: string): Tokens {
  const found = block.matchAll(/--nd-([a-z-]+): (\d+) (\d+) (\d+);/g);
  return Object.fromEntries(
    [...found].map(([, name, r, g, b]) => [name, [Number(r), Number(g), Number(b)]]),
  ) as Tokens;
}

function luminance(rgb: number[]): number {
  const [r = 0, g = 0, b = 0] = rgb.map((value) => {
    const channel = value / 255;
    return channel <= 0.04045 ? channel / 12.92 : ((channel + 0.055) / 1.055) ** 2.4;
  });
  return 0.2126 * r + 0.7152 * g + 0.0722 * b;
}

function contrast(theme: Tokens, front: string, back: string): number {
  const [low = 0, high = 0] = [theme[front]!, theme[back]!].map(luminance).sort((a, b) => a - b);
  return (high + 0.05) / (low + 0.05);
}

const TEXT = [
  ...["bg", "surface", "surface-alt", "subtle"].flatMap((back) => [
    ["text", back],
    ["muted", back],
  ]),
  ["on-brand", "brand"],
  ["on-brand", "danger"],
  ["danger", "surface"],
  ["danger", "bg"],
  ...["success", "warning", "danger", "info"].map((tone) => [tone, `${tone}-bg`]),
] as [string, string][];
const GRAPHIC = ["control", "teal", "national", "copper", "brand"];

describe.each([
  ["claro", tokens(light)],
  ["escuro", { ...tokens(light), ...tokens(dark) }],
])("tokens do tema %s", (_name, theme) => {
  test.each(TEXT)("texto_%s_sobre_%s_tem_contraste_aa", (front, back) => {
    expect(contrast(theme, front, back)).toBeGreaterThanOrEqual(4.5);
  });

  test.each(GRAPHIC)("elemento_grafico_%s_tem_contraste_3_para_1", (name) => {
    expect(contrast(theme, name, "surface")).toBeGreaterThanOrEqual(3);
  });

  test("texto_estrutural_tem_contraste_aa", () => {
    expect(contrast(theme, "on-structural", "structural")).toBeGreaterThanOrEqual(4.5);
  });
});
