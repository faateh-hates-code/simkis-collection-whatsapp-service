# Simkis Collection — Self-Hosted WhatsApp Automation Service

Self-hosted Express + `@whiskeysockets/baileys` WhatsApp micro-service for **Simkis Collection** (`https://www.simkiscollection.pk`).

## 1. Deploy to Render (Separate Account)

1. Push this `simkis-creation-whatsapp-service` folder to a new GitHub repository.
2. Create a free Upstash Redis database (separate from any other store so WhatsApp auth keys never collide).
3. In your new [Render.com](https://render.com) account, click **New + → Web Service** and connect the repository:
   - **Runtime**: Node (`>= 20`)
   - **Build Command**: `pnpm install` (or `npm install`)
   - **Start Command**: `node index.js`
4. Add these **Environment Variables** in Render:
   - `API_SECRET` — generate a new long random string (must match `WHATSAPP_API_SECRET` in Vercel).
   - `STOREFRONT_URL` — `https://www.simkiscollection.pk` (allows automatic retries of queued order messages via `/api/whatsapp-jobs`).
   - `DEFAULT_BUSINESS_PHONE` — Ami's WhatsApp Business number in `923XXXXXXXXX` format (e.g. `923176246164`).
   - `UPSTASH_REDIS_REST_URL` — from your new Upstash Redis database.
   - `UPSTASH_REDIS_REST_TOKEN` — from your new Upstash Redis database.
5. Deploy the Render service.

## 2. Pair Ami's WhatsApp Business Phone

1. Once Render shows live/running, open:
   - `https://<your-render-service>.onrender.com/qr` *(or `/pair` to link by 8-digit code)*
2. When prompted for browser auth, enter any username and your `API_SECRET` as the password.
3. On Ami's phone: **WhatsApp Business → Settings → Linked Devices → Link a Device** and scan the QR (or enter the pairing code from `/pair`).
4. Session keys are saved automatically in Upstash Redis (`simkis:auth:*`) so Render restarts stay connected.

## 3. Connect Simkis Collection (Vercel)

In **Vercel → Project Settings → Environment Variables** (Production & Preview), set:

```env
WHATSAPP_SERVICE_URL=https://<your-render-service>.onrender.com
WHATSAPP_API_SECRET=<same-secret-as-Render-API_SECRET>
ADMIN_WHATSAPP_NUMBER=923176246164
```

Then **Redeploy** the Vercel project.

> **Security**: Never share `API_SECRET`, `UPSTASH_REDIS_REST_TOKEN`, `SESSION_DATA`, or `/qr` screenshots.
