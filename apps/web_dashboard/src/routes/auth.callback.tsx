import { createFileRoute } from "@tanstack/react-router";

import { CallbackPage } from "@/components/login/CallbackPage";

export const Route = createFileRoute("/auth/callback")({
  head: () => ({ meta: [{ title: "Acesso | CnesData" }] }),
  component: CallbackPage,
});
