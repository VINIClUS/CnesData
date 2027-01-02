import { Button } from "@/components/ui/button";
import { StatePanel } from "@/components/ui/state-panel";
import { t } from "@/i18n/pt-BR";

export function RouteError() {
  return (
    <div className="mx-auto w-full max-w-3xl p-4">
      <StatePanel
        kind="error"
        title={t.routeError.title}
        description={t.routeError.description}
        action={
          <Button type="button" onClick={() => window.location.reload()}>
            {t.routeError.reload}
          </Button>
        }
      />
    </div>
  );
}
