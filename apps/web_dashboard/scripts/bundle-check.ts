#!/usr/bin/env bun
import { readFileSync, readdirSync } from "node:fs";
import { basename, dirname, join, resolve } from "node:path";
import { gzipSync } from "node:zlib";

const _MAIN_BUDGET = 200 * 1024;
const _ROUTE_BUDGET = 100 * 1024;
const _DIST = resolve(process.argv[2] ?? join(dirname(import.meta.dir), "dist"));
const _ASSETS = join(_DIST, "assets");

function gzipSize(p: string): number {
  return gzipSync(readFileSync(p)).length;
}

type Bucket = { name: string; budget: number };

function entryAsset(): string {
  const html = readFileSync(join(_DIST, "index.html"), "utf8");
  const tags = html.match(/<script\b[^>]*>/g) ?? [];
  const entry = tags.find((tag) => /\btype="module"/.test(tag));
  const src = entry?.match(/\bsrc="\/assets\/([^"]+)"/)?.[1];
  if (!src) throw new Error("entry_script=missing");
  return src;
}

const entry = entryAsset();

function classify(file: string): Bucket {
  if (basename(file) === entry) return { name: "main", budget: _MAIN_BUDGET };
  return { name: "route", budget: _ROUTE_BUDGET };
}

const files = readdirSync(_ASSETS)
  .filter((f) => f.endsWith(".js"))
  .map((f) => join(_ASSETS, f));

let failed = 0;
for (const f of files) {
  const size = gzipSize(f);
  const { name, budget } = classify(f);
  const status = size <= budget ? "OK" : "FAIL";
  if (status === "FAIL") failed += 1;
  const sizeKb = (size / 1024).toFixed(1);
  const budgetKb = (budget / 1024).toFixed(0);
  console.log(`${status} ${name} ${f} ${sizeKb}KB (budget ${budgetKb}KB)`);
}

if (failed > 0) {
  console.error(`bundle:check failed: ${failed} chunks over budget`);
  process.exit(1);
}
