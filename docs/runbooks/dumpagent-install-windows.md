# dumpagent — Instalação Windows (MVP1 manual)

## Pré-requisitos

- Windows 10/11 ou Windows Server 2016+
- Privilégios de administrador na máquina
- Relógio sincronizado (NTP < 1min skew) — ver `edge-ntp-setup.md`
- Acesso de rede HTTPS ao `central_api` + bucket MinIO de uploads
- `fbclient.dll` 64-bit presente (caso driver CGO — verificar com Spec 0)

## Arquivos entregues

- `dumpagent-v<versão>-windows-amd64.zip` — contém `dumpagent.exe` (amd64) e
  `sihd-helper.exe` (x86); manter ambos no mesmo diretório.

Distribuição pelo domínio público do R2 (`releases.cnesdata.com.br`) — sem
credencial. A versão corrente do canal `stable` está em `dumpagent/stable/latest.json`;
para uma versão específica, usar `dumpagent/<versão>/`. Ver `dumpagent-release.md` para o
contrato do manifesto.

```powershell
$base = "https://releases.cnesdata.com.br/dumpagent"
$manifest = Invoke-RestMethod "$base/stable/latest.json"
$art = $manifest.artifacts.'windows-amd64'
Invoke-WebRequest -Uri $art.url -OutFile "dumpagent-$($manifest.version)-windows-amd64.zip"
```

## Verificação de integridade

```powershell
$hash = (Get-FileHash ".\dumpagent-$($manifest.version)-windows-amd64.zip" -Algorithm SHA256).Hash
if ($hash.ToLower() -ne $art.sha256) { throw "sha256_mismatch expected=$($art.sha256) got=$hash" }
```

Se o R2 estiver inacessível, `$art.fallback_url` aponta para o mesmo `.zip` como asset do
GitHub Release — mesmo SHA256, verificação idêntica.

## Extração + posicionamento

```powershell
Expand-Archive -Path ".\dumpagent-$($manifest.version)-windows-amd64.zip" `
  -DestinationPath "C:\Program Files\CnesAgent"
```

## Configuração

Criar `C:\Program Files\CnesAgent\config.env`. **As chaves de banco usam o
prefixo da fonte** (`CNES_`/`SIHD_`/`BPA_`) — `resolveFB` em
`cmd/dumpagent/path_config.go` não lê `DB_HOST`/`DB_USER`/etc sem prefixo; um
agente configurado com os nomes sem prefixo sobe com `DB_PATH` vazio e senha
`masterkey` padrão (achado H6, ver `docs/edge-agent-audit-2026-09-20.md`).
**Nunca coloque a senha aqui** — `config.env` vira uma chave de registro
(`Environment` do serviço), legível por qualquer usuário autenticado na
máquina (ACL padrão de `HKLM\SYSTEM\...\Services`). Use
`dumpagent set-secret cnes` para a senha (armazenamento DPAPI).

`INTENT` e `TIPO_EXTRACAO` selecionam juntos o tipo de extração CNES — ambos
default `cnes_estabelecimentos`. `INTENT` é o que `_FATO_SUBTYPE_FOR`
(`central_api/routes/jobs.py`) casa para resolver o `fato_subtype`; o valor
errado aqui 422a a mint (H10, ver findings). `TIPO_EXTRACAO` viaja no mesmo
payload mas hoje `central_api` só valida que não é vazio, sem consumir o
valor — **mesmo assim, sobrescreva os dois juntos** (mesmo valor) para não
divergirem quando esse campo passar a ser lido. Omitir ambos é seguro; só
sobrescreva para `cnes_profissionais`/`cnes_equipes`.
`COD_MUN_IBGE` é o código IBGE de 6 dígitos anexado ao manifest de upload —
default `TENANT_ID` quando omitido, só precisa divergir onde o tenant não for
o próprio código IBGE:

```env
CENTRAL_API_URL=https://api.cnesdata.gov.br
TENANT_ID=354130
COMPETENCIA_YYYYMM=202601
INTENT=cnes_estabelecimentos
TIPO_EXTRACAO=cnes_estabelecimentos
COD_MUN_IBGE=354130
CNES_DB_HOST=localhost
CNES_DB_PORT=3050
CNES_DB_PATH=C:\Programa CNES\database\CNES.GDB
CNES_DB_USER=SYSDBA
CNES_DB_CHARSET=WIN1252
DUMP_MAX_JITTER_SECONDS=1800
FIREBIRD_DLL=C:\Programa CNES\fbclient.dll
```

Para consultas históricas do SIHD2 no banco local do piloto, acrescentar:

```env
SIHD_DB_PATH=C:\Datasus\SIHD2\BDSIHD2.GDB
SIHD_DB_USER=UKNOWN
SIHD_CLIENT_DLL=C:\Windows\SysWOW64\gds32.dll
```

`SIHD_CLIENT_DLL` precisa ser absoluto e apontar para o cliente Firebird 1.5
de 32 bits carregado pelo SIHD2. O auxiliar exige sessão de console ativa e
usa attach local; não tenta TCP. Ver o método observado em
`docs/data-dictionary-sihd-hospital.md#informações-de-conexão`.
Esta configuração ainda não deve ser ativada no piloto: a #297 está bloqueada
porque o SIHD2 adiciona e remove temporariamente um usuário Firebird antes e
depois do attach, enquanto o auxiliar somente leitura não autentica sem essa
alteração administrativa.

## Senha do Firebird

Antes ou depois do install, como Administrator:

```powershell
cd "C:\Program Files\CnesAgent"
.\dumpagent.exe set-secret cnes
```

Para o SIHD2, executar também `.\dumpagent.exe set-secret sihd` com a credencial
efetiva do usuário `UKNOWN` somente após resolver o bloqueio da #297. A senha
do `sihd2.ibb` não é a dessa conexão, e o segredo DPAPI sozinho não permite o
attach do auxiliar no piloto.

Prompt interativo (não ecoa); armazena `secrets/cnes.dpapi` sob a raiz de
estado do agente (`%ProgramData%\CnesAgent`, machine-wide — ver H5 no
findings).

## Instalação como Serviço

Abrir PowerShell como Administrator:

```powershell
cd "C:\Program Files\CnesAgent"
.\dumpagent.exe install --config "C:\Program Files\CnesAgent\config.env"
```

`--config` escreve as chaves não-secretas do arquivo no valor de registro
`Environment` do próprio serviço (`HKLM\SYSTEM\CurrentControlSet\Services\
CnesDumpAgent`), que o SCM injeta no processo ao iniciar. Chaves com nome
sugerindo segredo (`PASSWORD`, `SECRET`, `TOKEN`, `APIKEY`) são rejeitadas
com um aviso — use `set-secret` para essas.

Output esperado: `installed service=CnesDumpAgent exe=C:\...\dumpagent.exe`

Verificar:

```powershell
Get-Service CnesDumpAgent
```

## Iniciar

```powershell
Start-Service CnesDumpAgent
```

Aguardar 30s e verificar logs (raiz de estado é **machine-wide**, não
`%LOCALAPPDATA%` — mesma para o serviço e para qualquer sessão admin):

```powershell
Get-Content "$env:ProgramData\CnesAgent\logs\dumpagent.log" -Tail 30
```

Procurar por: `boot version=v0.1.0 mode=run` + `machine_id_resolved` + `worker_started`.

## Desinstalação

`dumpagent.exe uninstall` para o serviço se estiver rodando, remove o
registro do SCM e desregistra a fonte de eventlog — nessa ordem. É
idempotente (rodar duas vezes não é erro). **Por padrão preserva o estado**
(certs, secrets, fila, delta store, audit log) — mesmo comportamento que o
runbook de rollback espera ao copiar `logs/*` depois do uninstall
(`docs/runbooks/dumpagent-rollback.md`, passo 8).

```powershell
.\dumpagent.exe uninstall
Remove-Item "C:\Program Files\CnesAgent" -Recurse -Force
```

Não é necessário `Stop-Service` manual antes — o comando já para o serviço
se necessário.

### Descomissionamento completo (residual zero)

Para remover também o estado do agente (ex.: trocando de município/tenant,
ou desativando o posto), use `--purge`:

```powershell
.\dumpagent.exe uninstall --purge
Remove-Item "C:\Program Files\CnesAgent" -Recurse -Force
```

`--purge` remove a raiz de estado inteira (`%ProgramData%\CnesAgent`):
certs, secrets DPAPI, fila (`queue/outbox.db`), delta store, audit log,
`machine_id`, `config.yaml`, `CLOCK_FATAL.txt` se presente.

### Checklist de verificação pós-desinstalação

```powershell
Get-Service CnesDumpAgent -ErrorAction SilentlyContinue   # espera: erro/ausente
Test-Path "HKLM:\SYSTEM\CurrentControlSet\Services\CnesDumpAgent"  # espera: False
Get-Process dumpagent -ErrorAction SilentlyContinue        # espera: nada
Test-Path "$env:ProgramData\CnesAgent"                      # False só após --purge
```

Se `Get-Service` ainda retornar o serviço com `Status=Running` mesmo após
`uninstall` reportar sucesso, o processo não foi parado a tempo — pare-o
manualmente (`Stop-Process`) e reexecute `uninstall` (idempotente).

## Troubleshooting

| Sintoma | Causa provável | Ação |
|---|---|---|
| `already_running lock=dumpagent` | Outra instância rodando | `Get-Process dumpagent*` + kill |
| `CLOCK_FATAL.txt` aparece | Skew > 60min | `w32tm /resync` + restart service |
| `firebird_open` erro | `CNES_DB_PATH` errado (nome sem prefixo é ignorado) ou fbclient.dll ausente | Verificar config.env usa `CNES_DB_*` + `Test-Path` |
| Logs vazios, service parado | Config.env malformado | Executar `dumpagent.exe run` em foreground para ver erro |
| AV bloqueia exe | Whitelist necessária | Ver seção "AV whitelist" abaixo |

## AV whitelist

Alguns antivírus municipais tratam executáveis Go não-assinados como suspeitos.
Whitelist path `C:\Program Files\CnesAgent\dumpagent.exe` no AV do município.
Binary signing fica para uma release futura — ver "Fora de escopo" em
`dumpagent-release.md`.
