# NTP Sync em Edge Machines

## Por quê

O agente mede o desvio do relógio (skew) ao iniciar e o registra no log `ntp_skew`: até 1 min é
normal, de 1 a 5 min é aviso e de 5 a 60 min é erro, sem parar o agente.
Skew de 60 min ou mais trava o dumpagent (`CLOCK_FATAL.txt` escrito em boot).

## Windows

### Verificar status atual

```powershell
w32tm /query /status
```

Campos importantes:
- `Last Successful Sync Time:` — deve ser < 24h
- `Source:` — servidor NTP atualmente em uso

### Resync manual

```powershell
Stop-Service w32time
w32tm /unregister; w32tm /register
Start-Service w32time
w32tm /resync /force
```

### Configurar time server

Use servidores públicos (NTP.br e pool.ntp.org):

```powershell
w32tm /config /manualpeerlist:"a.st1.ntp.br,0x8 br.pool.ntp.org,0x8" `
  /syncfromflags:manual /reliable:yes /update
Restart-Service w32time
```

Verificar skew após resync:

```powershell
w32tm /monitor /computers:br.pool.ntp.org
```

## Linux (systemd)

```bash
sudo timedatectl set-ntp true
sudo systemctl restart systemd-timesyncd
timedatectl status
```

Ou com chrony:

```bash
sudo apt install chrony
sudo systemctl enable --now chrony
chronyc sources
```

## Verificação pós-setup

```powershell
# Windows
w32tm /stripchart /computer:br.pool.ntp.org /samples:3 /dataonly
# Esperado: offset < 1s
```

```bash
# Linux
chronyc tracking
```

## Troubleshooting

| Sintoma | Causa | Ação |
|---|---|---|
| `CLOCK_FATAL.txt` presente | Skew de 60 min ou mais | `w32tm /resync /force`, reiniciar dumpagent |
| Linha `"msg":"ntp_skew"` com `"level":"error"` no log JSON (a chave `level` sai duas vezes; a outra é `"level":"INFO"`) | Skew de 5 min a menos de 60 min | `w32tm /resync /force` |
| NTP resync falha | Firewall bloqueia UDP 123 | Liberar porta 123 para NTP server |
