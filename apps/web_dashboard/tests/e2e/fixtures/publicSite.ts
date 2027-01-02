import { expect, test as base } from "./oidc";

export const PUBLIC_PATHS = [
  "/",
  "/recursos",
  "/sobre",
  "/contato",
  "/precos",
  "/privacidade",
  "/termos",
  "/ajuda",
] as const;

export const test = base.extend({
  context: async ({ context }, provide) => {
    await context.route("**/api/v1/dashboard/auth/me", (r) => r.fulfill({ status: 401, body: "" }));
    await provide(context);
  },
});

export { expect };
