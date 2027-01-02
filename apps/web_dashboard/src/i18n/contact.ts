export const contact = {
  meta: {
    title: "Contato | CnesData",
    description:
      "Converse sobre o CnesData: acesso antecipado, participação em piloto ou contato geral.",
  },
  hero: {
    eyebrow: "Contato",
    title: "Comece pelo seu município.",
    description:
      "Conte o que você precisa entender. Vamos conversar sobre os dados e o contexto da sua equipe.",
  },
  guide: {
    title: "Vamos entender\no seu contexto.",
    description:
      "Este é um canal para acesso antecipado, conversa sobre pilotos ou dúvidas sobre a proposta.",
    topics: [
      { title: "Acesso antecipado", text: "Conhecer a plataforma e sua evolução." },
      { title: "Piloto municipal", text: "Explorar o uso com a equipe e as fontes locais." },
      { title: "Contato geral", text: "Compartilhar uma dúvida ou sugestão." },
    ],
    email: "Prefere e-mail?",
    sensitive: "Não envie dados de pacientes, documentos ou credenciais de sistemas.",
  },
  form: {
    title: "Conte seu interesse",
    labels: {
      name: "Nome",
      email: "E-mail",
      interest: "Interesse",
      organization: "Instituição ou município",
      role: "Função",
      message: "O que você gostaria de resolver?",
    },
    placeholders: {
      name: "Seu nome",
      email: "nome@instituicao.gov.br",
      optional: "Opcional",
      message: "Conte um pouco do seu contexto.",
    },
    interests: {
      early_access: "Acesso antecipado",
      pilot: "Piloto municipal",
      contact: "Contato geral",
    },
    privacy: "Usamos seus dados para responder ao contato. Leia a",
    privacyLink: "política de privacidade",
    submit: "Enviar mensagem",
    submitting: "Enviando...",
    note: "O envio não cria uma conta nem garante participação em um piloto.",
  },
  errors: {
    nameRequired: "Informe seu nome.",
    nameMax: "O nome deve ter até 120 caracteres.",
    emailRequired: "Informe seu e-mail.",
    emailInvalid: "Informe um e-mail válido.",
    emailMax: "O e-mail deve ter até 254 caracteres.",
    organizationMax: "A instituição deve ter até 200 caracteres.",
    roleMax: "A função deve ter até 120 caracteres.",
    messageMax: "A mensagem deve ter até 2000 caracteres.",
  },
  status: {
    submitting: {
      title: "Enviando sua mensagem",
      text: "Aguarde a confirmação. Os dados do formulário serão preservados.",
    },
    received: {
      title: "Mensagem recebida.",
      reply: "Vamos responder pelo e-mail",
      text: "Seu interesse foi registrado. Esta confirmação não cria uma conta nem aprova acesso ao município.",
      back: "Voltar ao início",
    },
    failed: {
      validation: {
        title: "Alguns campos não foram aceitos pelo servidor.",
        text: "Seus dados foram preservados. Revise as informações e envie de novo.",
      },
      rate_limited: {
        title: "Muitas tentativas em pouco tempo a partir da sua conexão.",
        text: "Seus dados foram preservados. Aguarde alguns minutos antes de enviar de novo, ou use o e-mail.",
      },
      unavailable: {
        title: "O serviço está temporariamente indisponível.",
        text: "Seus dados foram preservados. Tente novamente ou envie um e-mail para o projeto.",
      },
      network: {
        title: "Sem conexão para concluir o envio.",
        text: "Seus dados foram preservados. Tente novamente ou envie um e-mail para o projeto.",
      },
    },
    retry: "Tentar novamente",
    sendEmail: "Enviar por e-mail",
  },
  mailSubject: {
    early_access: "Acesso antecipado ao CnesData",
    pilot: "Piloto do CnesData",
    contact: "Contato sobre o CnesData",
  },
} as const;
