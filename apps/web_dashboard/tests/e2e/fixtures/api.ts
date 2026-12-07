import { expect } from "@playwright/test";
import type { BrowserContext, Route } from "@playwright/test";

import { ACCESS_TOKEN } from "./oidc";

type AuthenticatedResponse = {
  json: unknown;
  tenantId?: string;
  status?: number;
  headers?: Record<string, string>;
};

export async function authenticatedJson(route: Route, options: AuthenticatedResponse) {
  const request = route.request();
  expect(request.headers().authorization).toBe(`Bearer ${ACCESS_TOKEN}`);
  expect(request.headers()["x-tenant-id"]).toBe(options.tenantId);
  const { tenantId: _tenantId, ...response } = options;
  await route.fulfill(response);
}

export const AWS_ME = {
  subject: "e2e-subject",
  issuer: "https://cognito-idp.us-east-2.amazonaws.com/us-east-2_Example",
  email: "gestor@example.test",
  display_name: "Gestor",
};
export const MEMBERSHIPS = [
  { tenant_id: "354130", municipality_name: "Presidente Epitácio", role: "gestor" },
];

export async function routeDiscovery(context: BrowserContext) {
  await context.route("**/api/v1/dashboard/auth/me", (r) => authenticatedJson(r, { json: AWS_ME }));
  await context.route("**/api/v1/dashboard/memberships", (r) =>
    authenticatedJson(r, { json: MEMBERSHIPS }),
  );
}
