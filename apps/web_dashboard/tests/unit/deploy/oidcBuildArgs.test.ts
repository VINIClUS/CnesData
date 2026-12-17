import { readFileSync } from "node:fs";
import { resolve } from "node:path";

import { expect, test } from "vitest";

import { buildOidcSettings } from "@/auth/oidcSettings";
import { parseEnv } from "@/lib/env";

const DOCKERFILE = readFileSync(resolve(__dirname, "../../../Dockerfile"), "utf8");

const OIDC_VARS = ["VITE_OIDC_AUTHORITY", "VITE_OIDC_CLIENT_ID", "VITE_OIDC_REDIRECT_URI"];
const PRODUCTION_OIDC_VARS = ["VITE_OIDC_DOMAIN"];
const ORIGIN = "https://cnesdata.com.br";
const COGNITO_ISSUER = /^https:\/\/cognito-idp\.us-east-2\.amazonaws\.com\/us-east-2_[0-9A-Za-z]+$/;

function distBuildEnv(): Record<string, string> {
  const stages = DOCKERFILE.replace(/\\\n/g, " ").split(/^FROM /m);
  const stage = stages.find((body) => /^\S+ AS dist-build\n/.test(body)) ?? "";
  const line = stage.split("\n").find((text) => text.startsWith("ENV ")) ?? "";
  const items = line.trim().split(/\s+/).slice(1);
  const entries = items.map((item): [string, string] => {
    const separator = item.indexOf("=");
    return [item.slice(0, separator), item.slice(separator + 1)];
  });
  return Object.fromEntries(entries);
}

test("Dockerfile declara ARG e ENV para as variáveis OIDC do build", () => {
  for (const name of [...OIDC_VARS, ...PRODUCTION_OIDC_VARS]) {
    expect(DOCKERFILE).toContain(`ARG ${name}`);
    expect(DOCKERFILE).toContain(`ENV ${name}=$${name}`);
  }
});

test("Dockerfile mantém vazias por padrão as variáveis OIDC só de produção", () => {
  for (const name of PRODUCTION_OIDC_VARS) {
    expect(DOCKERFILE).toContain(`ARG ${name}=""`);
  }
});

test("stage dist-build do Dockerfile fixa as variáveis OIDC de produção", () => {
  const env = distBuildEnv();
  for (const name of [...OIDC_VARS, ...PRODUCTION_OIDC_VARS]) {
    expect(env[name], name).toBeTruthy();
  }
});

test("OIDC do stage dist-build gera settings de produção do Cognito", () => {
  const env = parseEnv(distBuildEnv());
  const settings = buildOidcSettings(env, ORIGIN);

  expect(env.VITE_RUNTIME_POLICY).toBe("production");
  expect(settings.authority).toMatch(COGNITO_ISSUER);
  expect(settings.redirect_uri).toBe(`${ORIGIN}/auth/callback`);
  expect(settings.metadata?.issuer).toBe(settings.authority);
  expect(settings.metadata?.authorization_endpoint).toBe(
    `${env.VITE_OIDC_DOMAIN}/oauth2/authorize`,
  );
});
