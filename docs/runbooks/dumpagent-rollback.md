# dumpagent — Rollback

> **A volta ao agente Python está obsoleta desde o MIG-014 (#280, 2026-12-06).** O servidor só
> aceita o protocolo raw (`/api/v1/edge/*`), e o agente Python falava o protocolo legado. Não
> execute os passos 3 a 6. O passo 8 segue válido para coleta de evidência; não use `--purge` no
> passo 2.

> **Máquina com versão ruim do agente Go:** reinstale à mão a versão Go anterior, como na seção
> abaixo. O agente ainda não lê o manifesto de update, então o kill switch de
> [dumpagent-release.md](dumpagent-release.md#rollback--kill-switch-operacional) não muda nada em
> máquina já instalada: só troca a versão que o canal oferece a quem baixa por ele.

## Voltar para a versão Go anterior

**Não ensaiado.** Os comandos vêm de [dumpagent-install-windows.md](dumpagent-install-windows.md) e
do código do agente. Nenhum registro no repositório mostra este downgrade feito numa máquina real,
nem uma versão antiga abrindo a fila e o delta store gravados por uma mais nova.

### Escolha a versão

Situação das versões publicadas em 2026-12-23, segundo o código de cada tag:

| Versão | Serve de destino? |
|---|---|
| `v0.0.1-rc.3` | Não: não tem o cliente do protocolo raw. Só existe no GitHub Release; o download pelo domínio público dá 404 |
| `v0.1.0`, `v0.1.1` | Não: não têm o cliente do protocolo raw |
| `v0.1.2` | Só com `AGENT_RAW_MODE=true` no `config.env`; sem isso usa o protocolo legado. Não serve para CNES_LOCAL: tem o mesmo extrator da `v0.1.3-rc.1` |
| `v0.1.3-rc.1` | Fala raw, mas não serve para CNES_LOCAL: grava o raw quase todo nulo (#764) |
| `v0.1.3-rc.2` | Fala raw e tem o conserto da #764 |

Se nenhuma versão anterior servir, pare o serviço (`Stop-Service CnesDumpAgent`) e publique uma
versão nova com a correção pelo job do Jenkins ([dumpagent-release.md](dumpagent-release.md)).
Versão já publicada não é refeita: o job recusa a mesma tag.

### Troque o binário

No PowerShell como Administrador. Baixe e confira antes de remover o serviço:

```powershell
$version = "<versão escolhida>"   # com o v, ex.: v0.1.3-rc.2
$manifest = Invoke-RestMethod "https://releases.cnesdata.com.br/dumpagent/$version/release.json"
$art = $manifest.artifacts.'windows-amd64'
$zip = "$env:TEMP\dumpagent-$version-windows-amd64.zip"
Invoke-WebRequest -Uri $art.url -OutFile $zip
$hash = (Get-FileHash $zip -Algorithm SHA256).Hash
if ($hash.ToLower() -ne $art.sha256) { throw "sha256_mismatch expected=$($art.sha256) got=$hash" }
```

Remova o serviço sem `--purge`, para manter certificado, senhas, fila e logs. Guarde o binário
ruim e instale o anterior com o mesmo `config.env`:

```powershell
cd "C:\Program Files\CnesAgent"
.\dumpagent.exe uninstall
Get-Service CnesDumpAgent -ErrorAction SilentlyContinue   # não deve listar nada
Move-Item .\dumpagent.exe ".\dumpagent-ruim-$(Get-Date -Format 'yyyyMMdd-HHmm').exe"
Expand-Archive -Path $zip -DestinationPath .
.\dumpagent.exe version                                    # deve mostrar a versão escolhida
.\dumpagent.exe install --config "C:\Program Files\CnesAgent\config.env"
Start-Service CnesDumpAgent
Get-Content "$env:ProgramData\CnesAgent\logs\dumpagent.log" -Tail 30
```

Se um comando falhar, pare antes do seguinte. O log é JSON e o nome do evento está em `"msg"`.
Procure `boot` com a versão escolhida e `machine_id_resolved`. Os dois saem antes da checagem do
certificado, então procure também `mtls_init_ok` (certificado carregado) e `startup_jitter` (chegou
à espera: certificado carregado, trava obtida e relógio não reprovado). `mtls_init_fatal` indica que
o certificado não carregou: ver [Registro do
agente](dumpagent-install-windows.md#registro-do-agente). O primeiro job pode demorar até
`DUMP_MAX_JITTER_SECONDS`.

Se houver CNES_LOCAL, enfileire um FULL da competência corrente, não um DELTA: a forma da
identidade no delta store e o schema do raw mudam entre versões. Antes, espere todo DELTA `PENDING`
ou `LEASED` dela ficar terminal (passos 2 e 3 da seção sobre a #764 em
[dumpagent-release.md](dumpagent-release.md)).

Versões anteriores à correção da #822 não leem o `state\delta.db` cifrado: o DELTA falha com
`raw_committed_key=invalid` até o FULL ser confirmado. Elas voltam a gravar CPF em claro nesse
arquivo; a próxima versão com a correção detecta essa escrita e refaz o arquivo cifrado ao iniciar. Não apague
`secrets\delta_identity.dpapi` na volta.

O resto desta página é o procedimento antigo, de Go para Python.

## Quando executar

- Taxa de `FailJob(retryable=false)` Go > 20% em janela 1h após cutover
- Corrupção de Parquet detectada (diff shadow > 0 em produção)
- Crash-loop do service (panic threshold atingido)
- Decisão operacional em coordenação com central

## Tempo estimado

15 min por máquina. Sem downtime significativo — Python retoma fila do mesmo ponto.

## Pré-requisitos

- Acesso admin à máquina
- ZIP da última versão Python salvo localmente em `C:\CnesAgent_Backup\`
- Senha Firebird + caminho CNES.GDB preservados

## Procedimento

### 1. Parar serviço Go

```powershell
Stop-Service CnesDumpAgent -Force
# aguarda até 30s para SCM reportar STOPPED
Get-Service CnesDumpAgent
```

Confirmar `Status: Stopped`.

### 2. Desinstalar serviço Go

```powershell
cd "C:\Program Files\CnesAgent"
.\dumpagent.exe uninstall
```

Output esperado: `uninstalled service=CnesDumpAgent`.

### 3. Reinstalar Python

Opção A — wheel instalado via pip:

```powershell
# Se pip + Python ainda presentes:
pip install dump-agent==<ultima_py_stable>
# ou:
pip install C:\CnesAgent_Backup\dump_agent-<versao>-py3-none-any.whl
```

Opção B — PyInstaller frozen (recomendado se pip foi removido):

```powershell
Expand-Archive "C:\CnesAgent_Backup\dump_agent_py-<versao>.zip" "C:\Program Files\CnesAgentPy"
```

### 4. Configurar env Python

Criar `C:\Program Files\CnesAgentPy\.env` com mesmas vars da instalação Go
(TENANT_ID, DB_HOST, DB_PATH, DB_PASSWORD etc).

### 5. Reinstalar serviço Python

Windows com NSSM (mecanismo usado pelo Python):

```powershell
# nssm.exe baixado previamente em C:\CnesAgent_Backup\
C:\CnesAgent_Backup\nssm.exe install CnesDumpAgent `
  "C:\Python313\python.exe" "-m dump_agent.main"
C:\CnesAgent_Backup\nssm.exe set CnesDumpAgent AppDirectory "C:\Program Files\CnesAgentPy"
C:\CnesAgent_Backup\nssm.exe set CnesDumpAgent AppEnvironmentExtra (Get-Content "C:\Program Files\CnesAgentPy\.env" -Raw)
```

Ou se instalação original usa outro método (InstallAnywhere etc), seguir
documentação do instalador original.

### 6. Iniciar Python

```powershell
Start-Service CnesDumpAgent
Get-Content "$env:ProgramData\CnesAgent\logs\dump_agent.log" -Tail 30
```

Nota: a raiz de estado do agente Go é `%ProgramData%\CnesAgent`
(machine-wide, não por-usuário — ver H5 em `docs/edge-agent-audit-2026-09-20.md`).
Se o agente Python usa outra convenção de path, ajustar o passo 8 abaixo
para a raiz correta de cada um antes de copiar.

Procurar por boot Python esperado (formato `YYYY-MM-DD HH:MM:SS INFO ...`).

### 7. Notificar central

Via e-mail / Telegram para operador central:
- Tenant rolled back: `PE/354130`
- Timestamp: `<ISO8601>`
- Motivo resumido
- Versão Python ativa

### 8. Preservar logs Go para post-mortem

```powershell
$backup = "C:\CnesAgent_Backup\rollback-$(Get-Date -Format 'yyyyMMdd-HHmm')"
New-Item -ItemType Directory $backup -Force
Copy-Item "$env:ProgramData\CnesAgent\logs\*" $backup -Recurse
Copy-Item "$env:ProgramData\CnesAgent\CLOCK_FATAL.txt" $backup -ErrorAction SilentlyContinue
```

Passo 2 (`dumpagent.exe uninstall`) preserva este estado por padrão — não
usar `--purge` aqui, ou não haverá nada para copiar neste passo.

Upload para central para análise.

## Verificação pós-rollback

- [ ] `Get-Service CnesDumpAgent` → Running
- [ ] Últimos logs mostram `worker_started` Python
- [ ] Próximos 30min: pelo menos 1 job completed no central dashboard
