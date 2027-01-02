import { useSyncExternalStore } from "react";

import { Button } from "@/components/ui/button";
import { StatePanel } from "@/components/ui/state-panel";
import { t } from "@/i18n/pt-BR";

function subscribe(onChange: () => void) {
  window.addEventListener("online", onChange);
  window.addEventListener("offline", onChange);
  return () => {
    window.removeEventListener("online", onChange);
    window.removeEventListener("offline", onChange);
  };
}

export function RouteError() {
  const online = useSyncExternalStore(subscribe, () => navigator.onLine);
  return (
    <div className="mx-auto w-full max-w-3xl p-4">
      <StatePanel
        kind="error"
        title={t.routeError.title}
        description={online ? t.routeError.description : t.routeError.offline}
        action={
          <Button
            type="button"
            aria-disabled={!online}
            onClick={() => online && window.location.reload()}
          >
            {t.routeError.reload}
          </Button>
        }
      />
    </div>
  );
}
