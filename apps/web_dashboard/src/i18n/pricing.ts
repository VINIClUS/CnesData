export type Plan = {
  id: "basico" | "profissional" | "enterprise";
  name: string;
  description: string;
  price: string;
  features: readonly string[];
};

export const pricing = {
  hero: {
    eyebrow: "Planos e preços",
    title: "Uma leitura para cada escala de rede.",
    description:
      "Uma proposta para municípios e consórcios. Valores ilustrativos, sem contratação nesta fase.",
  },
  period: "por mês · valor ilustrativo",
  button: "Conversar sobre este plano",
  note: "As condições serão definidas e aceitas separadamente antes de qualquer contratação.",
  plans: [
    {
      id: "basico",
      name: "Básico",
      description: "Para começar a leitura municipal",
      price: "R$ 149",
      features: [
        "Até 10 usuários",
        "Panorama e reconciliação",
        "Relatórios padrão",
        "Histórico por competência",
      ],
    },
    {
      id: "profissional",
      name: "Profissional",
      description: "Para uma equipe que explora a rede",
      price: "R$ 299",
      features: [
        "Até 50 usuários",
        "Exploração de estabelecimentos e vínculos",
        "Produção SUS e tendências",
        "Exportação e relatórios avançados",
      ],
    },
    {
      id: "enterprise",
      name: "Enterprise",
      description: "Para grandes redes e consórcios",
      price: "R$ 799",
      features: [
        "Usuários ilimitados",
        "Integrações e customizações",
        "Visão de múltiplos municípios",
        "Acompanhamento dedicado",
      ],
    },
  ] as const satisfies readonly Plan[],
} as const;
