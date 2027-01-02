import type { ServingOverview } from "@/api/hooks/useServingOverview";
import { Metric } from "@/components/ui/metric";
import { formatNumber } from "@/lib/format";

function _competenciaBR(competencia: string): string {
  const [year, month] = competencia.split("-");
  return `${month}/${year}`;
}

export function KpiGrid({ overview }: { overview: ServingOverview }) {
  const { kpis } = overview;
  const compStr = _competenciaBR(overview.competencia);
  return (
    <dl className="grid grid-cols-2 gap-6 border-b pb-6 lg:grid-cols-4">
      <Metric
        label={`Correspondências ${compStr}`}
        value={formatNumber(kpis.match_count)}
        context="local × nacional"
      />
      <Metric
        label="Divergências"
        value={formatNumber(kpis.conflict_count)}
        context={`${formatNumber(kpis.reconciled_row_count)} registros reconciliados`}
      />
      <Metric label="Profissionais ativos" value={formatNumber(kpis.active_professional_count)} />
      <Metric
        label="Só local / só nacional"
        value={`${formatNumber(kpis.local_only_count)} / ${formatNumber(kpis.national_only_count)}`}
      />
    </dl>
  );
}
