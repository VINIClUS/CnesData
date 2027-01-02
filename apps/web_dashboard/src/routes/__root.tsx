import { HeadContent, Outlet, createRootRoute, useRouter } from "@tanstack/react-router";
import { useEffect } from "react";
import { createPortal } from "react-dom";

import { marketing } from "@/i18n/marketing";

function useHeadingFocusOnNavigation() {
  const router = useRouter();
  useEffect(
    () =>
      router.subscribe("onResolved", ({ fromLocation, pathChanged }) => {
        if (!fromLocation || !pathChanged) return;
        document.querySelector("h1")?.focus({ preventScroll: true });
      }),
    [router],
  );
}

function RootLayout() {
  useHeadingFocusOnNavigation();
  return (
    <>
      {createPortal(<HeadContent />, document.head)}
      <Outlet />
    </>
  );
}

export const Route = createRootRoute({
  head: () => ({ meta: [{ title: marketing.meta.defaultTitle }] }),
  component: RootLayout,
});
