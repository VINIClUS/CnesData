# Interface do CnesData.pen: especificação da entrega

## Context

`CnesData.pen` define um visual novo (Manrope, IBM Plex, verde e calcário, claro e escuro) e 19 telas com seus estados. O dashboard atual tem só panorama agregado, ativação e páginas públicas. A API entrega apenas resumos por município, então a maioria das telas autenticadas não tem dado para mostrar.

Resultado esperado: as telas funcionando em `develop`, com o backend que falta, um teste E2E de comportamento por funcionalidade e três auditorias (compute, slop, custo e espera) com as correções já no merge.

**Decisões do dono**
- Vertical completa, interface e backend.
- Nome e CNS mascarado saem só por rota autenticada, com log de acesso. CPF e CNS completo nunca saem.
- O gestor do município aprova pedidos de acesso em uma tela nova.
- Autorização até o merge em `develop`. Release, apply de IAM e produção ficam fora.

## O que diverge do .pen

| Item | O que farei |
|---|---|
| "Acesso local" com senha (2 quadros da tela 10) | Não implementar: o login é só Cognito com PKCE, e o app nunca envia senha |
| Sino de notificações no topo | Omitir: não há tela nem dado de notificação |
| Números de exemplo no login e nas páginas públicas | Manter com o rótulo "dados demonstrativos" |
| `/planos` | Aplicar o visual à rota `/precos`, ainda com `noindex` e fora dos menus |
| Tela de revisão de pedidos | Desenhar antes no `.pen`, com o agente `pen-designer`, e salvar |
| Telas sem versão mobile | Uma coluna e menu recolhível, seguindo os quadros mobile existentes |

**Limites que continuam em produção depois do merge**
- O CNES nacional não tem ingestão ligada. Até lá, o confronto mostra "fonte ausente".
- Nome e tipo de estabelecimento não são enviados pelo agente. O PR B6 muda isso; publicações antigas mostram só o código CNES.
- As rotas novas dependem do apply de IAM do PR B1.

## Backend (base `origin/develop`)

Leitor único de publicações: membership e entitlement → run publicado da competência → `RunManifest` → sha256 → polars só com as colunas necessárias. Reutiliza `services/serving_access.py` e `services/serving_entitlement.py` da `central_api`. Cache LRU pequeno por objeto, pois publicações são imutáveis. Publisher, materialize e `serving/` não mudam.

| PR | Conteúdo | Depende |
|---|---|---|
| B1 | ADR 0010 (PII em rota autenticada; exceção ao ADR 0008 para pedidos de acesso) e IAM `dynamodb:Query` em `TENANT#*` | – |
| B2 | Leitor publicado, `GET /competences`, `/runs`, `/sources` | B1 |
| B3 | `GET /overview`, `/workforce`, `POST /assignments/search`, `GET /assignments/{id}` | B2 |
| B4 | `GET /production`: série de 6 competências, grupos SIGTAP, AIH distinta, sobreposição SIA/BPA | B2 |
| B5 | Conferência: `GET` e `POST /assignments/{id}/note`, com revisão e 409 em conflito | B3 |
| B6 | Processor tolera e carrega nome e tipo do estabelecimento (schema v2); depois, em PR próprio, o agente Go envia as colunas | – |
| B7 | `GET /establishments` e `/establishments/{cnes}` | B3, B6 |
| B8 | Pedidos de acesso: criar, listar os meus, listar e decidir (gestor), runbook do primeiro gestor | B1 |
| B9 | Erros distintos no activate: expirado, usado, inválido | – |
| B10 | Exportação CSV no servidor, com log e escape de fórmula | B3 |

Regras fixadas:
- **Id do vínculo:** `run_id` mais a posição no arquivo publicado. É opaco, sem segredo novo na VPS e sem hash de CPF exposto. A nota usa uma chave calculada no servidor, por vínculo e competência.
- **CBO diferente:** parear só-local com só-nacional por pessoa e CNES quando o par é 1:1. Caso ambíguo continua como exclusivo.
- **Busca por nome é POST**, para o termo não cair em log de acesso. Respostas nominais usam `no-store`.
- **Pedido para município sem cadastro** recebe a mesma resposta, para não revelar quem é cliente.
- **Contagem atual de vínculos** junta linhas que diferem só em tipo de vínculo ou SUS. Não mudo esse KPI; abro uma issue.
- Toda rota atualiza `docs/contracts/openapi.json` e `apps/central_api/tests/iam_route_trace.py`.

## Frontend (`apps/web_dashboard`)

| PR | Telas do .pen | Depende |
|---|---|---|
| F1 | Tokens `nd-*` em `src/styles.css` e `tailwind.config.ts`, fontes woff2 self-hosted, componentes base, shell, menu mobile, code splitting | – |
| F2 | 12 a 15, 16, 17 a 19 (públicas) | F1 |
| F3 | 10 (entrar, concluindo, retorno com falha) | F1 |
| F4 | 01 Panorama com os 5 estados e o seletor de competência | F1, B3 |
| F5 | 02 e 03 Reconciliação, comparação e conferência | F4, B5 |
| F6 | 04 e 05 Estabelecimentos e ficha | F4, B7 |
| F7 | 06 Força de trabalho | F4, B3 |
| F8 | 07 Produção SUS | F4, B4 |
| F9 | 08 e 09 Fontes, execuções e autorizar agente | F4, B2, B9 |
| F10 | 11 Solicitar acesso e a tela de revisão do gestor | F1, B8 |
| F11 | Busca global (⌘K) e exportações | F5 a F8, B10 |

Restrições que já reprovam o PR ou a release:
- Assets só `js`, `css` e `woff2`; ícones e logo em SVG dentro do JSX.
- Nome de chunk sem ponto; chunk de entrada até 200 KB gzip e os demais até 100 KB.
- Sem script inline e sem `fetch` fora do cliente atual.
- Gráficos em SVG e CSS próprios, sem biblioteca nova.
- Texto legal preservado. A lista IBGE de municípios vai em um chunk sob demanda.
- Filtros, página e competência ficam na URL; nome buscado não fica.

## Testes E2E por funcionalidade

- **Playwright:** um spec por linha F, cobrindo caminho feliz, vazio, falha com nova tentativa, permissão, teclado e largura de 360 px. As respostas simuladas usam os tipos gerados do OpenAPI, para quebrar se o contrato mudar.
- **API:** um teste E2E por grupo de rotas com moto, do parquet publicado até a resposta HTTP. Inclui outro tenant negado e a prova de que CPF e CNS completo nunca aparecem.
- **Visual:** captura de cada tela nos dois temas, comparada com o PNG exportado do `.pen` por `visual-auditor`, `data-coherence-auditor` e `ux-field-auditor`.
- O workflow do dashboard não é check obrigatório. Só faço merge com ele verde mesmo assim.

## Auditorias

Cada uma roda em sessão limpa, sem ver minhas hipóteses, sobre o código atual e de novo sobre o código final.

1. **Compute:** medir antes e depois. Candidatos a confirmar: `stat()` em `cnes_infra/object_store/s3.py` baixa o objeto inteiro; saídas relidas no publisher; filtros repetidos em `sources/sia/serving.py`.
2. **Custo e espera:** contar chamadas DynamoDB e S3 por rota e fixar o número em teste. Candidatos: 2N leituras em `/memberships`, membership lida duas vezes, `auth/me` seguido de memberships em cascata, JWKS refeito a cada `kid` desconhecido, polling com a aba oculta.
3. **Slop:** um agente cataloga e um segundo tenta provar que cada item é necessário. Só sai o que o segundo não conseguir defender. Ficam fora os módulos WIP da #756 e as #865 e #875, que aguardam decisão do dono.

Achado confirmado vira PR pequeno (A1, A2, A3...), com teste que falha antes da correção ou medição registrada.

## Execução

1. **Materializar:** um EPIC e uma issue por PR no GitHub, spec em `docs/superpowers/specs/` e PNGs das telas exportados para os workers.
2. **Coordenação:** eu coordeno. Cada PR tem um worker Orca em worktree filho criado de `origin/develop`, no máximo 3 ao mesmo tempo (15 GB de RAM). Não leio arquivo com mais de 200 linhas; delego a `explorer`.
3. **Ciclo do PR:** worker escreve testes e código → `checker` → auditoria em sessão limpa → `fixer` nos achados → CI verde no commit exato → squash merge → próxima onda parte do `develop` novo.
4. **Ondas:** (1) B1, B6, B9, F1 e as auditorias; (2) B2, B8, F2, F3; (3) B3, B4, F4, F10; (4) B5, B7, B10, F7, F8, F9; (5) F5, F6, F11; (6) auditorias finais e correções. Dentro da onda, a fila respeita o limite de 3.
5. **Conflitos previsíveis:** `openapi.json`, navegação e `iam_route_trace.py` entram um PR por vez, com rebase antes do merge.

Paro e pergunto se precisar apagar código WIP, mudar regra de proteção do GitHub ou tocar em produção.

## Verificação final

- Python: `ruff check`, `ruff format --check`, `pyright`, `pytest` e `run_checks.sh scripts/quality/checks.d`.
- Dashboard: `lint`, `format:check`, `typecheck`, `test --coverage`, `CI=true bun run e2e`, `build`, `bundle:check` e o alvo Docker `dist`.
- Go: testes e lint do `dump_agent_go` no PR do agente. OpenTofu: testes nativos do B1.
- Percurso completo no navegador com a API em moto e dados sintéticos: entrar → panorama → diferença → conferência → ficha → produção → fontes → pedido e aprovação de acesso.
- `develop` verde após o último merge e documentação atualizada (`docs/architecture.md`, `apps/web_dashboard/CLAUDE.md`, `apps/central_api/CLAUDE.md`, índice de ADRs).
- Relatório final: PRs, medições antes e depois, achados mantidos com motivo, e a lista do que falta para produção (apply de IAM, release do agente, ingestão nacional, agenda do processor).
