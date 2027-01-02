import { Button } from "@/components/ui/button";
import { formatNumber } from "@/lib/format";

type Props = {
  page: number;
  pageSize: number;
  total: number;
  onPageChange: (page: number) => void;
};

export function Pagination({ page, pageSize, total, onPageChange }: Props) {
  const first = total === 0 ? 0 : (page - 1) * pageSize + 1;
  const last = Math.min(page * pageSize, total);
  const atStart = page <= 1;
  const atEnd = last >= total;
  return (
    <nav
      aria-label="Paginação"
      className="flex flex-wrap items-center justify-between gap-3 px-4 py-3.5"
    >
      <p aria-live="polite" className="text-xs text-nd-muted">
        {formatNumber(first)}–{formatNumber(last)} de {formatNumber(total)} registros
      </p>
      <div className="flex gap-2">
        <Button
          type="button"
          variant="secondary"
          aria-disabled={atStart}
          onClick={() => !atStart && onPageChange(page - 1)}
        >
          Anterior
        </Button>
        <Button
          type="button"
          variant="secondary"
          aria-disabled={atEnd}
          onClick={() => !atEnd && onPageChange(page + 1)}
        >
          Próxima
        </Button>
      </div>
    </nav>
  );
}
