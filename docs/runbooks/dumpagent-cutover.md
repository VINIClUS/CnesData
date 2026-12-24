# dumpagent Cutover — Python → Go

> **Histórico (2026-12-23).** `/api/v1/agents/status` e `apps/dump_agent` não existem mais.
> Do checklist, ainda valem o relógio ([edge-ntp-setup.md](edge-ntp-setup.md)), o SHA256 e a
> liberação no antivírus.
> Atual: [dumpagent-release.md](dumpagent-release.md) e
> [dumpagent-install-windows.md](dumpagent-install-windows.md).

## Visão Geral

Processo em 4 fases. Cada fase deve ser concluída e validada antes da próxima.

```
Fase A (1 sem)   Fase B (1-2 sem)   Fase C (3-4 sem)   Fase D (3 meses)
───────────────  ────────────────   ─────────────────  ──────────────
Shadow mode      Go ativo PE        Rollout tenants    Python deprecation
(PE apenas)      Python parado      manuais            manutenção → remove
```

## Checklist pré-cutover (aplicar a cada tenant)

- [ ] NTP sync verificado (`w32tm /query /status`, skew < 1min). Ver `edge-ntp-setup.md`.
- [ ] Versão Go baixada do bucket + SHA256 validado
- [ ] AV whitelist aplicado se ambiente tem AV restritivo
- [ ] `CnesDumpAgent_Backup\` populado com última versão Python (para rollback)
- [ ] Runbook `dumpagent-install-windows.md` revisado pelo operador local
- [ ] Runbook `dumpagent-rollback.md` disponível e impresso/salvo offline
- [ ] Janela de observação de 1h combinada com central

---

## Fase A — Shadow mode em PE (1 semana)

O modo shadow do agente (`DUMP_SHADOW_MODE`/`DUMP_SHADOW_DIR`) foi removido
no MIG-014 junto com o protocolo legado `/api/v1/jobs`: o agente só roda o
protocolo raw (`/api/v1/edge/*`) e não há mais extração local sem upload. Esta
fase fica como registro histórico do cutover Python → Go; para validar um
tenant novo, use a observação da Fase B.

## Fase B — Go ativo em PE (1-2 semanas)

### B.1 — Parar Python

```powershell
Stop-Service CnesDumpAgent
```

### B.2 — Desinstalar Python

Opcional — manter instalação como fallback local para rollback rápido:

```powershell
# backup antes de desinstalar
Copy-Item "C:\Program Files\CnesAgentPy" "C:\CnesAgent_Backup\" -Recurse
pip uninstall dump-agent -y
# ou remove pasta se PyInstaller
```

### B.3 — Instalar Go

Seguir `dumpagent-install-windows.md`.

### B.4 — Observação 14 dias

Operador central monitora diariamente via `/agents/status`:

```bash
curl -H "Authorization: Bearer $TOKEN" -H "X-Tenant-Id: 354130" \
  "https://api.cnesdata.gov.br/api/v1/agents/status?tenant_id=354130"
```

Métricas-alvo:
- `jobs_completed_7d` ≥ histórico Python (±10%)
- `jobs_failed_7d` ≤ 2 × histórico Python
- `last_seen` < 15min atrás
- `agent_version` inicia com `v0.1`

### B.5 — Critério de saída Fase B

- [ ] 14 dias sem rollback
- [ ] Fail rate estável
- [ ] Zero encoding issues reportados
- [ ] Zero clock skew incidents

---

## Fase C — Rollout multi-tenant (3-4 semanas)

Replicar Fase B para os demais tenants, 1-2 por semana:

1. Operador do tenant recebe link presigned + runbook install
2. Cutover com janela pré-agendada
3. 7 dias de observação antes de marcar "estável"

Taxa-alvo: 80% dos tenants migrados em 4 semanas.

### C.1 — Critério de saída Fase C

- [ ] ≥80% tenants migrados
- [ ] PE completou 30+ dias em Go
- [ ] Fail rate global Go ≤ fail rate global Python (baseline)

---

## Fase D — Deprecation Python (3 meses)

### D.1 — Banner DEPRECATED

Editar `apps/dump_agent/CLAUDE.md` adicionando no topo:

```markdown
> **⚠️ DEPRECATED — Migração Go em andamento**
>
> `dump_agent` Python está em modo manutenção desde `<data>`. Nova feature
> development acontece em `apps/dump_agent_go/`. Este app será removido em
> `<data + 3 meses>`. Bug-fixes críticos ainda aceitos.
```

### D.2 — Travar PRs não-críticos

Adicionar label `dumpagent-py-legacy` + GitHub CODEOWNERS para exigir
aprovação sênior em mudanças.

### D.3 — Tag final Python

Após 3 meses:

```bash
git tag dumpagent-py-v<N.M.P>-final
git push origin dumpagent-py-v<N.M.P>-final
```

### D.4 — Remoção

PR final:

```bash
git rm -r apps/dump_agent/
git commit -m "chore: remove apps/dump_agent (Python) após cutover completo"
```

Preservar `dumpagent-py-v<N.M.P>-final` para referência arqueológica.

---

## Contatos

- Operação central: `<nome>` — <email>
- Escalation: `<nome sênior>` — <phone>
- Grupo Telegram: `<link>`
