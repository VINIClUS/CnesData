export const preview = {
  demo: "dados demonstrativos",
  competencia: "SET 2026",
  reconciliation: {
    municipality: "Presidente Epitácio / SP",
    title: "Como as fontes se encontram",
    percent: "94,5%",
    percentLabel: "dos vínculos coincidem",
    segments: [
      { label: "Iguais", value: 1568, tone: "teal" },
      { label: "Diferentes", value: 42, tone: "copper" },
      { label: "Só local", value: 32, tone: "brand" },
      { label: "Só nacional", value: 18, tone: "national" },
    ],
    totals: [
      { label: "Iguais", value: 1568 },
      { label: "Diferentes", value: 42 },
      { label: "Exclusivos", value: 50 },
    ],
    differences: [
      { label: "Carga horária", value: 23 },
      { label: "Ocupação / CBO", value: 14 },
      { label: "Tipo de vínculo", value: 5 },
    ],
    source: "CNES local + nacional",
  },
  production: {
    title: "Produção SUS",
    amount: "R$ 2,84 mi",
    volume: "28.460 procedimentos / 96 AIHs",
    groups: [
      { label: "Exames laboratoriais", value: 432, tone: "teal" },
      { label: "Consultas médicas", value: 356, tone: "teal" },
      { label: "Diagnóstico por imagem", value: 335, tone: "teal" },
      { label: "Fisioterapia", value: 276, tone: "teal" },
    ],
    source: "SIA + SIHD",
  },
} as const;
