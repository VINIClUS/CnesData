# web_dashboard — Bun + React + TypeScript SPA

## Executive Summary

SPA Bun-built que provê login OIDC, página /activate (P4 device flow) e KPIs do serving ativo. Em
produção o build estático chama `https://api.cnesdata.com.br/api/v1` (outra origem, via CORS); em
dev e no default da imagem nginx usa `/api/v1` na mesma origem, por proxy. Stack: Bun 1.3, Vite 5,
React 18, TS strict, Tailwind 3.4, shadcn/ui, TanStack Router/Query, oidc-client-ts, Zod, ESLint,
Prettier, OxLint (replaces Biome), Vitest, Playwright, msw.

## Role

**Frontend único do CnesData.** Persona primária: gestor saúde municipal.
Persona secundária: técnico hospitalar redimindo `user_code` na rota
/activate. Sem backend próprio — toda lógica em central_api (FastAPI).

## Functionalities

- `/` — início: proposta, painel de exemplo, capacidades e convite ao piloto
- `/recursos` — página "Plataforma": reconciliação, rede e produção, proveniência
- `/sobre` — problema, abordagem, público e responsável (a política de privacidade remete a esta página)
- `/contato?interesse=acesso-antecipado|piloto|contato` — formulário de interesse (`LeadForm`); valor desconhecido cai em `contato`
- `/privacidade`, `/termos`, `/ajuda` — páginas legais/ajuda (`LegalPage`), conteúdo em `i18n/legal.ts`
- `/precos` — três planos com valores ilustrativos. Sem divulgação interna (fora de menu, rodapé e CTAs); acessível por URL direta; `noindex` via `head()` + `X-Robots-Tag` (nginx)
- `/login` — OIDC Auth Code + PKCE; formulário visual, e-mail vira `login_hint`
- `/auth/callback` — redirect handler
- `/activate` — RFC 8628 device code redemption (Task 20)
- `/overview` — KPIs da reconciliação CNES lidos só do serving ativo (`useServingOverview`);
  503 vira "dados ainda não publicados" (MIG-011)
- `/access-pending` — sessão OIDC sem membership; "Verificar acesso" refaz `/dashboard/memberships`
- Dark mode 3-state (light/dark/system) — toggle na topbar (no mobile, botão claro/escuro), persiste em localStorage

## Objectives

- LCP < 1.5s, TTI < 2s
- Bundle main ≤ 200KB gzipped
- Coverage 80% line / 70% branch
- Tipos do contrato gerados de `openapi.json` no CI e no build (só `api/marketingLeads.ts` os
  importa hoje, então o `typecheck` pega pouco drift)

## Limitations

- pt-BR único locale v1.0
- Abaixo de 1024 px a sidebar vira menu em painel; telas funcionam a partir de 360 px
- Sem WebSocket — apenas polling

## Requirements

**Bun 1.3 (versão do CI e do Dockerfile; instalar via https://bun.sh).** Backend: central_api em
:8000 (ver "Rodar localmente" em `../central_api/CLAUDE.md`).

**Env vars (`.env.local`, prefix `VITE_`):**

| Var                      | Obrigatória | Descrição                                     |
| ------------------------ | ----------- | --------------------------------------------- |
| `VITE_API_BASE_URL`      | não         | Default `/api/v1`; `VITE_RUNTIME_POLICY=production` recusa o default e exige `https://api.cnesdata.com.br/api/v1` (`src/lib/env.ts`) |
| `VITE_OIDC_AUTHORITY`    | opcional    | URL do issuer (ex.: user pool Cognito)        |
| `VITE_OIDC_CLIENT_ID`    | opcional    | `.env.example` usa `cnesdata-dashboard`       |
| `VITE_OIDC_REDIRECT_URI` | opcional    | Ex.: `http://localhost:5173/auth/callback`    |

Se `VITE_OIDC_AUTHORITY` estiver ausente o `oidc.ts` faz fail-soft (lazy
manager) — SPA carrega mas login falha controladamente.

## Module Map

| Path                            | Responsabilidade                                                                                                    |
| ------------------------------- | ------------------------------------------------------------------------------------------------------------------- |
| `src/main.tsx`                  | render React root                                                                                                   |
| `src/App.tsx`                   | providers (Theme + Query + Auth + Router)                                                                           |
| `src/routes/`                   | TanStack Router file-based                                                                                          |
| `src/routes/access-pending.tsx` | top-level (fora `_app` guard) — aviso de acesso pendente (sem membership)                                           |
| `src/routes/_app.overview.tsx`  | /overview KPIs do serving ativo (`useServingOverview`)                                                              |
| `src/api/client.ts`             | fetch wrapper, anexa Bearer + X-Tenant-Id                                                                           |
| `src/api/generated.ts`          | types gerados via openapi-typescript (gitignored)                                                                   |
| `src/api/hooks/`                | TanStack Query hooks; `useTenants`: memberships do OIDC                                                             |
| `src/auth/oidc.ts`              | UserManager config (lazy)                                                                                           |
| `src/auth/AuthProvider.tsx`     | context user                                                                                                        |
| `src/theme/ThemeProvider.tsx`   | 3-state (light/dark/system) + localStorage + matchMedia (v1.1)                                                      |
| `src/theme/useTheme.ts`         | hook export                                                                                                         |
| `src/components/ui/`            | base visual: button, field/input/textarea/select, badge, card, metric, data-table, pagination, state-panel, bars |
| `src/components/layout/`        | Shell, Sidebar, MobileMenu (`<dialog>`), MunicipalContext (município e competência), `navigation.ts` |
| `src/components/brand/`         | Logo / LogoMark (SVG inline)                                                                                        |
| `src/components/marketing/`     | PublicPage (cabeçalho, `<main>`, rodapé), PageHero, ContactLink, ReconciliationPreview; HeroSurface e afins: só login|
| `src/components/landing/`       | LandingPage (`/`): LandingHero + Capabilities                                                                       |
| `src/components/pricing/`       | PricingPage (`/precos`) + PricingCard                                                                               |
| `src/components/resources/`     | ResourcesPage (`/recursos`) + ProductionPreview                                                                     |
| `src/components/about/`         | AboutPage (`/sobre`)                                                                                                |
| `src/components/contact/`       | ContactPage (`/contato`) + LeadForm/useLeadForm/leadSchema; `contactInterest.ts` valida `?interesse`                |
| `src/components/login/`         | LoginPage + LoginForm (senha renderizada, nunca enviada)                                                            |
| `src/components/overview/`      | KpiGrid |
| `src/lib/env.ts`                | Zod-validated env                                                                                                   |
| `src/lib/format.ts`             | BRL, datas pt-BR, lag                                                                                               |
| `src/i18n/pt-BR.ts`             | strings do painel; `marketing.ts`, `landing.ts`, `pricing.ts`, `login.ts` para páginas públicas                     |
| `tests/unit/`                   | Vitest                                                                                                              |
| `tests/e2e/`                    | Playwright                                                                                                          |
| `tests/mocks/`                  | msw setup                                                                                                           |
| `eslint.config.js`              | ESLint flat config (typescript-eslint, react-hooks, react-refresh, jsx-a11y, import-x; eslint-config-prettier last) |
| `.prettierrc`                   | Prettier 3 config + tailwindcss plugin (`endOfLine: auto` for cross-OS)                                             |
| `.prettierignore`               | mirror of common ignores                                                                                            |
| `.oxlintrc.json`                | OxLint pre-commit config (correctness=error, suspicious=warn)                                                       |

## Commands

```bash
cd apps/web_dashboard
bun install
bun run codegen     # regen src/api/generated.ts
bun run dev         # vite :5173
bun run test
bun run e2e
bun run build
bun run lint
bun run typecheck
```

## Gotchas

- **Tokens em `sessionStorage`** (`auth/oidc.ts`). Nunca `localStorage` (risco de XSS).
- **Codegen:** `generated.ts` é gitignored. O CI roda `bun run codegen` e depois
  `git diff --exit-code src/api/generated.ts`, que não detecta nada em arquivo ignorado.
  Sempre rode `bun run codegen` após mudar openapi.json.
- **TanStack Router pathless layout:** `_app.tsx` é pathless; rotas filhas
  ficam em `/overview`, `/activate`, etc. (não `/_app/overview`).
- **Hard limits e convenção pt-BR de test names:** ver `CLAUDE.md` raiz —
  não duplicar aqui.
- **Bundle ≤ 200KB main gzipped** (CI gate em Task 17).
- **ESLint/Prettier/OxLint ignoram `routeTree.gen.ts` e `src/api/generated.ts`**
  — gerados automaticamente, fora do escopo de lint/format.
- **Pre-commit hook installed via `bun install` → `prepare`**: re-run if hook missing.
  In a worktree on Windows, the hook lives at `<repo-root>/.git/hooks/pre-commit`
  and runs `cd apps/web_dashboard && bunx lint-staged` so binaries resolve via
  the app's local `node_modules`.
- **OxLint pre-commit + ESLint CI**: OxLint is a subset of ESLint rules — fast
  guardrail in dev (~50ms), ESLint runs full coverage with React plugins in CI.
  Don't run both in CI; ESLint passing implies OxLint passing.
- **Prettier formats; ESLint lints**. Don't enable ESLint formatting rules —
  they're disabled by `eslint-config-prettier` (LAST entry in flat config).
- **`prettier-plugin-tailwindcss`** auto-sorts Tailwind classes; idempotent.
- **`endOfLine: "auto"`** in `.prettierrc` lets Windows + Linux both pass
  format:check despite different line endings (CRLF vs LF).
- **IdP:** Cognito (OIDC). Sem
  Keycloak nem seed de realm.
- **Acesso só por membership:** não há pedido de acesso no SPA; a concessão está em
  `docs/runbooks/dashboard-membership-grant.md`.
- **Páginas públicas usam `PublicPage` + `PageHero`** e seguem o tema; rodapé e plano em destaque ficam em `surface-structural`. `/login`
  ainda usa `HeroSurface` (classe `dark` literal). Número de exemplo sai de `i18n/preview.ts`, sempre com "dados demonstrativos".
- **Foco ao navegar:** `__root.tsx` foca o `h1` quando o pathname muda (não na abertura nem em âncora). O `h1` precisa de `tabIndex={-1}`.
- **Tokens de cor:** `--nd-*` (canais RGB) em `styles.css`, expostos como `nd-*` no Tailwind (`bg-nd-surface`,
  `text-nd-muted`). `background`, `primary`, `card` etc. são apelidos deles. Cor nova entra nos dois temas;
  `tokens.test.ts` cobra contraste AA. Sobre a superfície estrutural use `surface-structural`, que troca a cor do foco.
- **Navegação autenticada é a lista `NAV_ITEMS`** (`layout/navigation.ts`), usada pela sidebar e pelo menu mobile.
  Só rota existente entra; `count` opcional calcula o contador a partir do serving ativo.
- **`Shell` lê `useServingOverview`** para mostrar a competência: toda rota `_app` faz essa consulta (em cache).
- **`HeadContent` vai para `document.head` via `createPortal` em `__root.tsx`**: React 18 não hoista
  `<title>`/`<meta>`. `index.html` não tem `<title>` estático; o root route define o fallback e cada
  rota pública define o seu em `head()`. Só `/precos` emite `robots: noindex`.
- **Navegação pública é a lista estática `marketingNavigation.ts`** (Plataforma, Sobre, Contato).
  Não derivar do route tree; não reintroduzir `/precos` em header, rodapé ou CTAs.
- **Leads: `POST ${VITE_API_BASE_URL}/public/leads`** (`src/api/marketingLeads.ts`) → `central_api`
  `routes/public_leads.py`. Falha real (422/429/5xx/rede) sem simular sucesso; "Tentar novamente"
  só para indisponibilidade/rede; "Enviar por e-mail" em toda falha. Hosts de API vêm só de
  `VITE_API_BASE_URL` (build-arg do Dockerfile;
  prod = `https://api.cnesdata.com.br/api/v1`, local = `/api/v1` via proxy do Vite/nginx).
- **CSP `connect-src`:** na imagem nginx, recebe `${API_ORIGIN}` em runtime
  (`nginx/entrypoint.sh`); sem ele, chamadas cross-origin à API são bloqueadas. No dashboard
  estático de produção, segundo o IaC, vem de `infra/opentofu/modules/static-web/main.tf` e a CSP
  está em `report_only` (`infra/opentofu/env/prod/main.tf`).
- **`noindex` de `/precos` é pré-lançamento e configurável**: meta via build-arg
  `VITE_PRECOS_NOINDEX` (default `true`), header só na imagem nginx, via env de runtime
  `PRECOS_NOINDEX` (default
  `true`; `false` remove o header). Não é mecanismo de segurança.
- **Termos/Privacidade/Ajuda são rotas** (`/termos`, `/privacidade`, `/ajuda`, `components/legal/`).
  Seções com `pending: true` em `i18n/legal.ts` marcam pontos de negócio ainda não definidos.
- **Fontes self-hosted** (Manrope, IBM Plex Sans e Mono): `@font-face` em `styles.css` aponta só para os woff2 latin dos
  pesos usados. Não importe o CSS do `@fontsource`: ele emite `.woff`, que a release estática recusa.
- **Code splitting por rota** (`autoCodeSplitting`, desligado no Vitest). `chunkFileNames` troca ponto e `$` por `_`:
  a release estática só aceita `assets/<[A-Za-z0-9_-]+>-<hash 8>.(js|css|woff2)`.
- **Chunk de rota que não baixa:** `main.tsx` cancela `vite:preloadError`, senão o TanStack Router recarrega sozinho e,
  sem rede, troca o app pela tela de erro do navegador. Quem recarrega é o botão de `RouteError`, inativo offline.
- **Dark mode FOUC script** em `public/theme-init.js` (externo, por causa da CSP), carregado no
  `<head>` do `index.html`, aplica classe
  `.dark` antes do React montar — evita flash branco em system/dark.
  Mantém em sync com a chave `localStorage["cnesdata-theme"]`.
- **`/access-pending` fica FORA do `_app` guard**: `_app.tsx` redireciona para lá quando
  `/dashboard/memberships` vem vazio. Pedidos de acesso e status de agentes foram aposentados.
- **Leitura de produto é pointer-only (MIG-011):** `/overview` consome só
  `/dashboard/serving/cnes/overview`; as rotas legadas `/dashboard/overview` e `/faturamento/*`
  saíram da API — não reintroduzir. `useServingOverview` não refaz busca no foco da janela e repete 1x,
  nunca em 503 `active_serving_unavailable`.
- **Per-chunk bundle budget**: entrada do `index.html` ≤ 200KB gzipped, qualquer outro ≤ 100KB (gate em
  `scripts/bundle-check.ts`).
