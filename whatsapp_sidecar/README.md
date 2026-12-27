# Servidor de WhatsApp de Divi

Mantiene vinculado un número de WhatsApp (WhatsApp Web, `whatsapp-web.js`) y pasa los mensajes
a la API de Divi. Los comandos son los mismos que en el bot de grupos de Telegram:

- `/vincular CODIGO` (en privado): vincula tu cuenta de Divi. El código se genera en la web.
- `/grupos`, `/grupo NOMBRE` (en el grupo de WhatsApp: lo vincula a un grupo de Divi), `/saldo`, `/gastos`, `/gasto MONTO DESCRIPCION`.

Solo responde a mensajes que empiezan con `/`.

## Cómo funciona

1. Llega un mensaje al número vinculado.
2. El servidor lo firma (HMAC SHA-256 con `SHARED_SECRET`) y lo envía a `POST {BACKEND_URL}/v1/group-bot/whatsapp`.
3. La API contesta `{"reply": "..."}` y el servidor escribe esa respuesta en el mismo chat.

No guarda gastos ni mensajes: la sesión de WhatsApp vive en el volumen `/data/wa-session`.

## Variables (Railway)

| Variable | Valor |
|---|---|
| `BACKEND_URL` | `https://308jvhhj9f.execute-api.us-east-2.amazonaws.com` (el nombre viejo `GO_BACKEND_URL` también sirve) |
| `SHARED_SECRET` | El mismo valor que el secreto de GitHub `WAWEB_SHARED_SECRET` |
| `ALLOW_GROUPS` | `true` (por defecto) |

Servicio de Railway: repositorio `etl-expenses`, **Root Directory** `whatsapp_sidecar`, volumen montado en `/data`.
Si se cae o WhatsApp desvincula el número, abrí `https://<servicio>.up.railway.app/qr` (usuario `splitbot`,
contraseña `SHARED_SECRET`) y escaneá el QR desde WhatsApp → Dispositivos vinculados.
`/health` indica si está listo.
