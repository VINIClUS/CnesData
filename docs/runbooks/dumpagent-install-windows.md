# dumpagent — Instalação Windows (MVP1 manual)

Este runbook instala à mão o dumpagent, que lê os bancos do município e os envia à API central. Leia
antes de instalar, registrar ou remover o agente numa máquina Windows.

Ensaio em Windows real (2026-09-20, ver `docs/edge-agent-audit-2026-09-20.md`): `install --config`,
início do serviço, `uninstall` e `--purge`, com build anterior ao protocolo raw (envio em
`/api/v1/edge/*`). Registro, boot com certificado e envio raw não constam do ensaio.

## Pré-requisitos

- Windows 10/11 ou Windows Server 2016+, com privilégios de administrador
- Relógio sincronizado por NTP (protocolo de hora), diferença < 1min: ver `edge-ntp-setup.md`
- Acesso de rede HTTPS à API central (`central_api`)
- Servidor Firebird em host e porta (padrão `localhost:3050`), acessado pelo protocolo de rede
- Usuário do dashboard com acesso (membership, o vínculo do usuário ao município) para aprovar o
  registro: ver [concessão de acesso](dashboard-membership-grant.md)

## Arquivos entregues

`dumpagent-<versão>-windows-amd64.zip` contém `dumpagent.exe`. O download é pelo domínio público
(`releases.cnesdata.com.br`), sem credencial. O manifesto (JSON com versão, URL e hash) está
descrito em `dumpagent-release.md`. O agente ainda não se atualiza sozinho (trabalho em andamento).

> **Atenção: hoje baixe pelo canal `rc`, não pelo `stable`.** Canal é um ponteiro para a versão
> corrente. Em 2026-12-23, `stable` aponta para `v0.1.2` e `rc` para `v0.1.3-rc.2`. A `v0.1.2` não
> funciona numa instalação nova: sem `AGENT_RAW_MODE=true` usa o protocolo legado, que o servidor
> não aceita mais; com ele, grava CNES_LOCAL (base CNES do município) quase todo nulo (#764). A
> `v0.1.3-rc.2` é pré-release e é a única publicada que fala só raw e tem o conserto. Volte a
> `stable` quando ele apontar para uma versão com o conserto. Ver [Escolha a
> versão](dumpagent-rollback.md#escolha-a-versão).

```powershell
$base = "https://releases.cnesdata.com.br/dumpagent"
$channel = "rc"
$manifest = Invoke-RestMethod "$base/$channel/latest.json"
$manifest.version   # confira antes de seguir
$art = $manifest.artifacts.'windows-amd64'
Invoke-WebRequest -Uri $art.url -OutFile "dumpagent-$($manifest.version)-windows-amd64.zip"
```

## Verificação de integridade

```powershell
$hash = (Get-FileHash ".\dumpagent-$($manifest.version)-windows-amd64.zip" -Algorithm SHA256).Hash
if ($hash.ToLower() -ne $art.sha256) { throw "sha256_mismatch expected=$($art.sha256) got=$hash" }
```

Sem o domínio público, use `$art.fallback_url`: mesmo `.zip` no GitHub Release, mesmo SHA256.

## Extração + posicionamento

```powershell
Expand-Archive -Path ".\dumpagent-$($manifest.version)-windows-amd64.zip" -DestinationPath "C:\Program Files\CnesAgent"
```

## Configuração

Crie `C:\Program Files\CnesAgent\config.env`:

- As chaves de banco usam o prefixo da fonte (`CNES_`/`SIHD_`/`BPA_`). Nomes sem prefixo são
  ignorados (`resolveFB` em `cmd/dumpagent/path_config.go`).
- **Nunca coloque a senha aqui.** O arquivo vira um valor de registro legível por qualquer usuário
  autenticado na máquina. Use `set-secret` (abaixo).
- `COD_MUN_IBGE` é o código IBGE de 6 dígitos; se omitido, vale `TENANT_ID` (o município).

```env
CENTRAL_API_URL=https://api.cnesdata.com.br
TENANT_ID=354130
COD_MUN_IBGE=354130
CNES_DB_HOST=localhost
CNES_DB_PORT=3050
CNES_DB_PATH=C:\Programa CNES\database\CNES.GDB
CNES_DB_USER=SYSDBA
CNES_DB_CHARSET=WIN1252
DUMP_MAX_JITTER_SECONDS=1800
```

SIHD fica fora do piloto (#297): `docs/data-dictionary-sihd-hospital.md#informações-de-conexão`.

## Senha do Firebird

Como Administrator, antes ou depois do install:

```powershell
cd "C:\Program Files\CnesAgent"
.\dumpagent.exe set-secret cnes
```

O prompt não ecoa. A senha é cifrada pelo Windows (DPAPI), para a máquina toda, em
`%ProgramData%\CnesAgent\secrets\cnes.dpapi`. Ao trocá-la com o serviço rodando, reinicie-o.

## Registro do agente

**Não ensaiado em Windows real.**

O registro emite o certificado de cliente mTLS (TLS em que os dois lados se identificam), usado em
toda chamada. Sem ele o boot termina com `mtls_init_fatal`. No PowerShell Administrator, na pasta do
agente:

```powershell
.\dumpagent.exe register --tenant-id 354130 --base-url https://api.cnesdata.com.br
```

1. O comando imprime `user_code`, `verification_uri`, `complete_uri` e `expires_at` e espera.
2. Uma pessoa logada no dashboard, com acesso ao município, abre a `verification_uri` (página
   `/activate`), digita o código, escolhe o município e aprova.
3. O código dura 10 min por padrão (`AUTH_DEVICE_CODE_TTL`). Se expirar, o comando sai com código 6:
   rode de novo.

O município do certificado é o escolhido em `/activate`; escolha o mesmo de `TENANT_ID`.
`--tenant-id` é obrigatório, mas o código atual não o usa para mais nada. Em produção não passe
`--ca-pin` (CA pública).

Sucesso: `mtls_ok status=200` e depois `registered cert_path=... expires_at=...`. O comando sai com
0 mesmo quando o teste final falha (`mtls_check_failed`): não inicie o serviço. O certificado já foi
salvo; corrija a causa (rede, URL, recusa da API) e rode o registro com `--force`.

Certificado, chave e token de renovação ficam em `%ProgramData%\CnesAgent\auth`. Reinstalar sem
`--purge` os mantém. Se já houver certificado, o comando responde `already_registered (use
--force)`; para trocá-lo, use `--force` e reinicie o serviço se estiver rodando (o certificado é
carregado no boot). Se o município mudar, corrija também `TENANT_ID` e `COD_MUN_IBGE` no
`config.env` e reinstale o serviço (ver Troubleshooting).

## Instalação como Serviço

```powershell
cd "C:\Program Files\CnesAgent"
.\dumpagent.exe install --config "C:\Program Files\CnesAgent\config.env"
```

Rode como Administrator. Esperado: `installed service=CnesDumpAgent exe=C:\...\dumpagent.exe`.
`--config` copia as chaves para o valor de registro `Environment` do serviço. Chaves com cara de
segredo (`PASSWORD`, `SECRET`, `TOKEN`, `APIKEY`) são rejeitadas com aviso.

## Iniciar

```powershell
Start-Service CnesDumpAgent
Get-Content "$env:ProgramData\CnesAgent\logs\dumpagent.log" -Tail 30
```

Aguarde 30 s antes de ler o log. Ele é JSON, um evento por linha, com o nome em `"msg"`. Ordem do
boot: `boot` (com `"version"` igual à instalada), `machine_id_resolved`, `mtls_init_ok`,
`rotator_started`, `run_flags`, `ntp_skew` (ou `ntp_unreachable`) e `startup_jitter`.
`boot` e `machine_id_resolved` saem antes da checagem do certificado: não provam saúde.
`mtls_init_ok` só prova que o certificado local carregou. `startup_jitter` indica que o boot chegou
à espera: certificado carregado, trava de instância única obtida e relógio não reprovado (o boot
segue com `ntp_unreachable` ou skew `error`). A espera aleatória vai até `DUMP_MAX_JITTER_SECONDS`.
Depois dela saem `config_override` e `password_source` (ou `password_default_active`, senha padrão
em uso); daí em diante, fila vazia não gera evento. `raw_claim_failed` indica que a API recusou ou
não respondeu.

## Desinstalação

```powershell
.\dumpagent.exe uninstall
Set-Location C:\; Remove-Item "C:\Program Files\CnesAgent" -Recurse -Force
```

`uninstall` para o serviço e remove o registro dele e a fonte do log de eventos; pode rodar de novo
sem erro. **Preserva o estado** (certificado, senhas, fila, delta store e audit log), que o
`dumpagent-rollback.md` (passo 8) copia depois.

### Descomissionamento completo (residual zero)

Para zerar a máquina (desativar o posto ou mudar de município do zero), o primeiro comando vira
`.\dumpagent.exe uninstall --purge`. Ele apaga toda a raiz de estado (`%ProgramData%\CnesAgent`),
inclusive certificado e senhas. Para reinstalar, repita `set-secret` e `register`.

### Checklist de verificação pós-desinstalação

```powershell
Get-Service CnesDumpAgent -ErrorAction SilentlyContinue   # espera: erro/ausente
Test-Path "HKLM:\SYSTEM\CurrentControlSet\Services\CnesDumpAgent"  # espera: False
Get-Process dumpagent -ErrorAction SilentlyContinue        # espera: nada
Test-Path "$env:ProgramData\CnesAgent"                      # False só após --purge
```

Se o serviço seguir `Running`, pare o processo (`Stop-Process`) e rode `uninstall` de novo.

## Troubleshooting

| Sintoma | Causa provável | Ação |
|---|---|---|
| `mtls_init_fatal` | Sem certificado, ou ilegível | Ver [Registro do agente](#registro-do-agente) |
| `lock_failed` com err `create_mutex: ...` | Outra instância rodando | `Get-Process dumpagent*` + kill |
| `CLOCK_FATAL.txt` em `%ProgramData%\CnesAgent` | Skew (diferença de relógio) de 60 min ou mais | `w32tm /resync` + restart do serviço |
| `raw_source_failed` com source `CNES_LOCAL` (a conexão só abre no primeiro job) | `CNES_DB_PATH` errado (nome sem prefixo é ignorado), Firebird parado ou senha errada | Conferir Firebird e `config.env` (abaixo); senha: `set-secret cnes` e `Restart-Service CnesDumpAgent` |
| `raw_run_init` com `env_required var=TENANT_ID` | `TENANT_ID` ausente; linhas sem `=` são ignoradas | Corrigir `config.env` e reinstalar o serviço (abaixo) |
| `delta_store_open_failed` com `delta_identity_key=unavailable: secret_not_set`, `delta_identity_key=unavailable: unwrap_secret`, `delta_identity_key=mismatch` ou `delta_identity_key=invalid` | `secrets\delta_identity.dpapi` perdido, corrompido, trocado ou de outra máquina. `mismatch` também ocorre com a chave correta, se o `delta.db` foi trocado ou danificado | Ver "Chave do delta perdida" |
| `delta_store_open_failed` com `delta_identity_key=save`, `delta_identity_key=unavailable: read_secret` ou `delta_state_sync` | Falha ao gravar ou ler a chave, ou ao sincronizar o estado (disco cheio, arquivo preso, permissão). A chave não está perdida | **Não apague `delta.db`, chave nem fila.** Corrigir a causa e `Restart-Service CnesDumpAgent` |
| `delta_store_open_failed` com `delta_identity_key=generate` ou `delta_identity_key=derive` | Falha da criptografia do sistema ao criar ou preparar a chave | **Não apague nada.** `Restart-Service CnesDumpAgent`; se repetir, acione o suporte |
| `delta_store_open_failed` com `bbolt_open: timeout` | Outro processo está com o `delta.db` aberto | **Não apague nada.** Encerrar o outro processo e `Restart-Service CnesDumpAgent`. Ver "Banco preso por outro processo" |
| `delta_store_open_failed` com `delta_identity_migration` | Falha ao cifrar o estado antigo (disco cheio, arquivo aberto por outro processo); se a troca não ocorreu, o original fica intacto | Corrigir a causa e `Restart-Service CnesDumpAgent` |
| `delta_store_open_failed` com qualquer outro erro (ex.: `init_roots`, `restrict_state`, `ensure_dir`, outro `bbolt_open`) | Disco cheio, permissão ou arquivo inválido. Não indica chave perdida | **Não apague nada.** Corrigir a causa e `Restart-Service CnesDumpAgent`; se repetir, acione o suporte |
| `raw_source_failed` com `delta_record=unauthenticated` ou `delta_record=unsealed` | Registro ilegível no `state\delta.db` | Ver "Registro do delta corrompido" |
| AV bloqueia o exe | Whitelist necessária | Ver "AV whitelist" |

O `config.env` só é lido no `install`. Depois de corrigi-lo, rode `uninstall` (sem `--purge` e sem
apagar a pasta), `install --config` e `Start-Service`. Rodar `dumpagent.exe run` não ajuda a
diagnosticá-lo: não lê o arquivo e grava no mesmo log, não no console.

### CPF em cópias antigas do delta

A cifra vale para o `state\delta.db` atual. Blocos antigos do disco, cópias de sombra (VSS) e backups
feitos antes da atualização continuam com CPF em claro: trate-os como dado pessoal.

### Chave do delta perdida

Use este procedimento só com os erros da tabela que apontam para ele: ele apaga o estado e a fila. Com
`mismatch`, confira antes se o `delta.db` foi trocado; se foi, restaure o original.

O agente não inicia sem a chave que cifrou `state\delta.db`. Se houver cópia de
`secrets\delta_identity.dpapi` feita **nesta máquina**, restaure-a e reinicie o serviço. Sem ela, o
estado é ilegível e precisa ser refeito. **Não ensaiado em máquina real:**

```powershell
Stop-Service CnesDumpAgent
$root = "$env:ProgramData\CnesAgent"
Remove-Item "$root\state\delta.db", "$root\secrets\delta_identity.dpapi" -ErrorAction SilentlyContinue
Remove-Item "$root\queue" -Recurse -Force
Start-Service CnesDumpAgent
```

A fila sai junto porque um manifest dela, sem o estado pendente correspondente, trava a entrega dos
seguintes. As extrações que estavam nela não foram confirmadas: confira os jobs no servidor. Depois,
enfileire um FULL de CNES_LOCAL da competência corrente; ver [raw-edge-jobs.md](raw-edge-jobs.md).

### Banco preso por outro processo

O agente espera 5 s pela trava do `delta.db` e desiste:

```json
{"level":"ERROR","msg":"delta_store_open_failed","path":"C:\\ProgramData\\CnesAgent\\state\\delta.db","err":"bbolt_open: timeout"}
```

### Registro do delta corrompido

**Não ensaiado em máquina real.**

Sintoma: os jobs `DELTA` de CNES_LOCAL daquela competência falham sempre; jobs `FULL` e as outras
fontes seguem. No log
do serviço:

```json
{"level":"ERROR","msg":"raw_source_failed","source":"CNES_LOCAL","err":"raw_source_subtype=CNES_VINCULO: delta_record=unauthenticated"}
```

`unauthenticated` é um registro que não confere com a chave; `unsealed`, um registro fora do formato
cifrado. O `diagnose` não detecta o caso, porque só confere a chave.

Procedimento: enfileire um job `FULL` de CNES_LOCAL da **mesma competência** do job `DELTA` que
falhou (o log não a informa; é a do pedido de enqueue), com
`Idempotency-Key` nova, `sources` igual a `["CNES_LOCAL"]` e sem `cnes_snapshot_mode=DELTA`; ver
[raw-edge-jobs.md](raw-edge-jobs.md#enqueue). O `FULL` não lê os registros antigos e, quando o
servidor confirma o manifesto, substitui todos os dessa competência. Só então volte a enfileirar
`DELTA`. Não apague o `delta.db` nem a chave. Se o erro continuar depois do `FULL` confirmado,
verifique o disco da máquina.

## AV whitelist

Antivírus municipais podem suspeitar de Go não assinado: libere
`C:\Program Files\CnesAgent\dumpagent.exe` (assinatura: "Fora de escopo" em `dumpagent-release.md`).
