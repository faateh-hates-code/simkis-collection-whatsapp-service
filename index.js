import express from 'express';
import cors from 'cors';
import dotenv from 'dotenv';
import fs from 'fs';
import QRCode from 'qrcode';
import makeWASocket, {
  useMultiFileAuthState,
  makeCacheableSignalKeyStore,
  DisconnectReason,
  fetchLatestBaileysVersion,
  fetchLatestWaWebVersion,
  Browsers,
  BufferJSON,
} from '@whiskeysockets/baileys';
import { useRedisAuthState } from './redis-auth.js';
import { Redis } from '@upstash/redis';

dotenv.config();

// In-memory rolling log buffer for real-time observability via /logs
const recentLogs = [];
function addLog(level, ...args) {
  const msg = args.map((a) => (typeof a === 'object' ? JSON.stringify(a) : String(a))).join(' ');
  const entry = { time: new Date().toISOString(), level, msg };
  recentLogs.push(entry);
  if (recentLogs.length > 200) recentLogs.shift();
}
const origLog = console.log;
const origWarn = console.warn;
const origError = console.error;
console.log = (...args) => { origLog(...args); addLog('info', ...args); };
console.warn = (...args) => { origWarn(...args); addLog('warn', ...args); };
console.error = (...args) => { origError(...args); addLog('error', ...args); };

const app = express();
app.use(cors());
app.use(express.json());

const PORT = process.env.PORT || 3001;
const API_SECRET = process.env.API_SECRET;
const DEFAULT_BUSINESS_PHONE = (process.env.DEFAULT_BUSINESS_PHONE || '923176246164').replace(/\D/g, '') || '923176246164';
if (
  !API_SECRET ||
  API_SECRET === 'simkis_creation_whatsapp_secret_key_2026' ||
  API_SECRET === 'simkis_creation_whatsapp_secret_key_2026' ||
  API_SECRET === 'replace-with-a-long-random-secret'
) {
  throw new Error('Set API_SECRET to a unique, strong secret before starting the service.');
}

// These routes expose account credentials, pairing, diagnostics or privileged
// actions. Keep the existing API secret contract for storefront requests.
const administrativePaths = [
  '/qr-image', '/qr-status', '/qr', '/request-code', '/pair',
  '/export-session', '/reset', '/prekeys', '/logs', '/simulate-reply',
];
app.use(administrativePaths, (req, res, next) => {
  const authorization = req.get('authorization') || '';
  let supplied = '';
  if (authorization.startsWith('Bearer ')) supplied = authorization.slice(7);
  if (authorization.startsWith('Basic ')) {
    const credentials = Buffer.from(authorization.slice(6), 'base64').toString('utf8');
    const separator = credentials.indexOf(':');
    if (separator !== -1) supplied = credentials.slice(separator + 1);
  }
  if (API_SECRET && supplied === API_SECRET) return next();
  res.set('WWW-Authenticate', 'Basic realm="WhatsApp administration", charset="UTF-8"');
  return res.status(401).send('Authentication required');
});

let sock = null;
let isConnected = false;
let currentQR = null;
let currentPairingCode = null;
let reconnectAttempts = 0;
let isConnecting = false;
let socketReadyForPairing = false;
let reconnectTimer = null;
let socketEpoch = 0;
let isShuttingDown = false;
let currentWaVersion = null;
let lastDisconnectCode = null;
const MAX_RECONNECT_ATTEMPTS = 5;
const FALLBACK_WA_VERSION = [2, 3000, 1056658690];

// Cloud persistent Redis client (Upstash)
let redisClient = null;
if (process.env.UPSTASH_REDIS_REST_URL && process.env.UPSTASH_REDIS_REST_TOKEN) {
  redisClient = new Redis({
    url: process.env.UPSTASH_REDIS_REST_URL,
    token: process.env.UPSTASH_REDIS_REST_TOKEN,
  });
}

// In-memory + Upstash Redis persistent message cache for E2EE retries & history lookups
const messageStore = new Map();

// Baileys CacheStore-compatible retry counter shared across socket reconnects
const retryStore = new Map();
const msgRetryCounterCache = {
  get: (key) => retryStore.get(key),
  set: (key, value) => {
    if (retryStore.size >= 2000 && !retryStore.has(key)) {
      const oldestKey = retryStore.keys().next().value;
      retryStore.delete(oldestKey);
    }
    retryStore.set(key, value);
  },
  del: (key) => { retryStore.delete(key); },
  flushAll: () => { retryStore.clear(); },
};

async function getStoredMessage(id) {
  if (!id) return undefined;
  if (messageStore.has(id)) return messageStore.get(id);
  if (redisClient) {
    try {
      const data = await redisClient.get(`simkis:msg:${id}`);
      if (data) {
        const raw = typeof data === 'string' ? data : JSON.stringify(data);
        const parsed = JSON.parse(raw, BufferJSON.reviver);
        messageStore.set(id, parsed);
        return parsed;
      }
    } catch (e) {}
  }
  return undefined;
}

async function saveStoredMessage(id, message) {
  if (!id || !message) return;
  messageStore.set(id, message);
  if (messageStore.size > 2000) {
    const oldestKey = messageStore.keys().next().value;
    messageStore.delete(oldestKey);
  }
  if (redisClient) {
    try {
      const serialized = JSON.stringify(message, BufferJSON.replacer);
      await redisClient.set(`simkis:msg:${id}`, serialized, { ex: 86400 }); // 24 hours TTL
    } catch (e) {}
  }
}
// In-memory fallbacks for order tracking
const memPendingOrders = new Map();
const memReplied = new Map();

function normalizePkPhoneNumber(phone) {
  if (!phone) return '';
  const digits = phone.replace(/\D/g, '');
  if (digits.startsWith('0092') && digits.length === 14) return digits.slice(2);
  if (digits.startsWith('923') && digits.length === 12) return digits;
  if (digits.startsWith('03') && digits.length === 11) return '92' + digits.slice(1);
  if (digits.startsWith('3') && digits.length === 10) return '92' + digits;
  if (digits.startsWith('03')) return '92' + digits.slice(1);
  return digits;
}

async function savePendingOrder(phone, jid, orderData) {
  if (!orderData) return;
  const payload = {
    ...orderData,
    customerPhone: phone || orderData.customerPhone,
    status: 'awaiting_confirmation',
    requestedAt: Date.now(),
  };

  const keys = [];
  if (phone) {
    keys.push(`simkis:pending_order:${phone}`);
    keys.push(`simkis:pending_order:${phone}@s.whatsapp.net`);
  }
  if (jid) {
    keys.push(`simkis:pending_order:${jid}`);
    if (phone) {
      try {
        if (redisClient) {
          await redisClient.set(`simkis:jid_map:${jid}`, phone, { ex: 60 * 60 * 24 * 30 }); // 30 days
        }
      } catch (e) {}
    }
  }

  const serialized = JSON.stringify(payload);
  for (const k of keys) {
    try {
      if (redisClient) {
        // Confirmation window: 48 hours TTL
        await redisClient.set(k, serialized, { ex: 60 * 60 * 48 });
      }
    } catch (err) {
      console.error('⚠️ savePendingOrder error:', err.message);
    }
    memPendingOrders.set(k, { data: payload, expiresAt: Date.now() + 48 * 3600000 });
  }
}

async function getPendingOrder(phone, jid) {
  const keysToTry = [];
  if (phone) {
    keysToTry.push(`simkis:pending_order:${phone}`);
    keysToTry.push(`simkis:pending_order:${phone}@s.whatsapp.net`);
  }
  if (jid) {
    keysToTry.push(`simkis:pending_order:${jid}`);
  }

  for (const k of keysToTry) {
    try {
      if (redisClient) {
        const val = await redisClient.get(k);
        if (val) {
          return typeof val === 'string' ? JSON.parse(val) : val;
        }
      }
    } catch (err) {
      console.error('⚠️ getPendingOrder Redis error:', err.message);
    }
    const mem = memPendingOrders.get(k);
    if (mem && mem.expiresAt > Date.now()) return mem.data;
  }

  // If jid was provided (e.g. LID message), check if we have mapped it to a phone
  if (jid && !phone) {
    try {
      let mappedPhone = null;
      if (redisClient) {
        mappedPhone = await redisClient.get(`simkis:jid_map:${jid}`);
      }
      if (mappedPhone) {
        return await getPendingOrder(String(mappedPhone), null);
      }
    } catch (e) {}
  }

  return null;
}

async function isOrderAlreadyConfirmed(orderId) {
  if (!orderId) return false;
  try {
    if (redisClient) {
      const val = await redisClient.get(`simkis:order_confirmed:${orderId}`);
      if (val) return true;
    }
  } catch (e) {}
  return false;
}

async function markOrderConfirmed(orderId, phone, jid) {
  const keysToClear = [];
  if (phone) {
    keysToClear.push(`simkis:pending_order:${phone}`);
    keysToClear.push(`simkis:pending_order:${phone}@s.whatsapp.net`);
  }
  if (jid) {
    keysToClear.push(`simkis:pending_order:${jid}`);
  }

  if (orderId) {
    const orderRepliedKey = `simkis:replied:order:${orderId}`;
    memReplied.set(orderRepliedKey, Date.now() + 30 * 86400000);
    try {
      if (redisClient) {
        // Record that this order has completed its confirmation cycle (30 days)
        await redisClient.set(`simkis:order_confirmed:${orderId}`, 'true', { ex: 60 * 60 * 24 * 30 });
        await redisClient.set(orderRepliedKey, 'true', { ex: 60 * 60 * 24 * 30 });
      }
    } catch (e) {}
  }

  for (const k of keysToClear) {
    try {
      if (redisClient) {
        await redisClient.del(k);
      }
    } catch (err) {}
    memPendingOrders.delete(k);
  }
}

async function clearPendingOrder(phone, orderId) {
  if (phone) {
    const keys = [
      `simkis:pending_order:${phone}`,
      `simkis:pending_order:${phone}@s.whatsapp.net`,
    ];
    for (const k of keys) {
      try {
        if (redisClient) await redisClient.del(k);
      } catch (e) {}
      memPendingOrders.delete(k);
    }
  }
  if (orderId) {
    try {
      if (redisClient) {
        await redisClient.set(`simkis:order_confirmed:${orderId}`, 'true', { ex: 60 * 60 * 24 * 30 });
      }
    } catch (e) {}
  }
}

async function hasAlreadyReplied(orderId, phone, jid) {
  if (orderId) {
    const orderKey = `simkis:replied:order:${orderId}`;
    const exp = memReplied.get(orderKey);
    if (exp && exp > Date.now()) return true;
    try {
      if (redisClient) {
        const val = await redisClient.get(orderKey);
        if (val) return true;
      }
    } catch (err) {}
    return false;
  }

  const keysToTry = [phone, jid].filter(Boolean);
  for (const k of keysToTry) {
    const redisKey = `simkis:replied:${k}`;
    const exp = memReplied.get(redisKey);
    if (exp && exp > Date.now()) return true;
    try {
      if (redisClient) {
        const val = await redisClient.get(redisKey);
        if (val) return true;
      }
    } catch (err) {}
  }
  return false;
}

// Recursively unwrap ephemeral, view-once, and edited message envelopes
function unwrapMessage(msg) {
  if (!msg) return {};
  let m = msg;
  while (
    m?.ephemeralMessage?.message ||
    m?.viewOnceMessage?.message ||
    m?.viewOnceMessageV2?.message ||
    m?.documentWithCaptionMessage?.message ||
    m?.editedMessage?.message
  ) {
    m =
      m.ephemeralMessage?.message ||
      m.viewOnceMessage?.message ||
      m.viewOnceMessageV2?.message ||
      m.documentWithCaptionMessage?.message ||
      m.editedMessage?.message;
  }
  return m;
}

function extractMessageText(rawMessage) {
  if (!rawMessage) return '';
  const message = unwrapMessage(rawMessage);
  return (
    message.conversation ||
    message.extendedTextMessage?.text ||
    message.imageMessage?.caption ||
    message.videoMessage?.caption ||
    message.buttonsResponseMessage?.selectedButtonId ||
    message.buttonsResponseMessage?.selectedDisplayText ||
    message.templateButtonReplyMessage?.selectedId ||
    message.templateButtonReplyMessage?.selectedDisplayText ||
    message.listResponseMessage?.title ||
    message.listResponseMessage?.singleSelectReply?.selectedRowId ||
    ''
  ).trim();
}

function isStandalonePositiveConfirmation(text) {
  if (!text) return false;
  const raw = text.trim();

  // If message contains questions, commas, semicolons, or line breaks, do NOT auto-reply
  if (raw.includes('?') || raw.includes(',') || raw.includes(';') || raw.includes('\n')) {
    return false;
  }

  // Words that mean the customer has special instructions, questions, or change requests
  const conditionWords = new Set([
    'but', 'change', 'cancel', 'address', 'size', 'deliver', 'delivery', 'time', 'date', 'late', 'urgent',
    'kab', 'kahan', 'lekin', 'magar', 'badal', 'pehle', 'baad', 'parso', 'kal',
    'wrong', 'galat', 'galti', 'nahi', 'nahin', 'no', 'dont', 'not', 'stop', 'wait', 'ruko', 'kitne', 'pesy', 'paise'
  ]);

  const clean = raw.toLowerCase().replace(/[.!*#_~-]/g, ' ').trim();
  const words = clean.split(/\s+/).filter(Boolean);

  if (words.length === 0 || words.length > 3) {
    return false;
  }

  for (const w of words) {
    if (conditionWords.has(w)) {
      return false;
    }
  }

  const normalizedPhrase = words.join(' ');

  const singleWords = new Set([
    'yes', 'yess', 'yesss', 'yup', 'yep', 'yeah',
    'ok', 'okay', 'okk', 'okey', 'k',
    'done', 'confirm', 'confirmed', 'sure',
    'haan', 'han', 'hanji', 'haa', 'ha',
    'g', 'ji', 'jee',
    'theek', 'thik', 'thek', 'sahi',
    'ہاں', 'جی', 'اوکے', 'ہاںجی'
  ]);

  const multiWordAffirmations = new Set([
    'theek hai', 'thik hai', 'thek hai', 'sahi hai',
    'yes please', 'yes done', 'yes confirm', 'yes sir',
    'ok done', 'ok confirm', 'ok bhej do', 'ok send', 'ok sir', 'okay done',
    'haan bhej do', 'han bhej do', 'hanji bhej do', 'g bhej do', 'jee bhej do',
    'bhej do', 'bhej dein', 'bhejdein', 'kar do', 'kar dain', 'kardo',
    'g theek hai', 'ji theek hai', 'jee theek hai', 'bilkul theek',
    'done confirm', 'yes confirmed', 'g haan', 'haan ji', 'yes ok',
    'ٹھیک ہے', 'بھیج دو', 'جی ہاں'
  ]);

  if (singleWords.has(normalizedPhrase) || multiWordAffirmations.has(normalizedPhrase)) {
    return true;
  }

  if (words.length === 2 && singleWords.has(words[0]) && singleWords.has(words[1])) {
    return true;
  }

  return false;
}

async function handleIncomingAutoReply(msg) {
  if (!sock || !isConnected) {
    console.log('⚠️ [Auto-Reply] Skipped: WhatsApp socket not open');
    return;
  }
  if (!msg.message) return;
  if (msg.key?.fromMe) {
    console.log('ℹ️ [Auto-Reply] Skipped: Message fromMe=true');
    return;
  }

  const remoteJid = msg.key?.remoteJid;
  if (!remoteJid) return;

  // Ignore group chats, status/broadcasts
  if (remoteJid.endsWith('@g.us') || remoteJid.includes('broadcast')) return;

  const text = extractMessageText(msg.message);
  console.log(`💬 [Auto-Reply] Received text from ${remoteJid}: "${text}"`);
  if (!text) return;

  // 1. Check if customer sent an affirmation ("yes", "ok", "theek hai", etc.)
  if (!isStandalonePositiveConfirmation(text)) {
    console.log(`ℹ️ [Auto-Reply] Ignored text "${text}" (not standalone confirmation)`);
    return;
  }

  // 2. Resolve phone number from JID, v7 Alt fields, or Baileys v7 LID->PN mapping
  let phone = '';
  let pnCandidate =
    (remoteJid.endsWith('@s.whatsapp.net') ? remoteJid : '') ||
    (msg.key?.remoteJidAlt?.endsWith('@s.whatsapp.net') ? msg.key.remoteJidAlt : '') ||
    (msg.key?.participantAlt?.endsWith('@s.whatsapp.net') ? msg.key.participantAlt : '') ||
    msg.key?.senderPn ||
    msg.key?.participantPn ||
    (msg.participant?.endsWith('@s.whatsapp.net') ? msg.participant : '');

  if (!pnCandidate && remoteJid.endsWith('@lid') && sock?.signalRepository?.lidMapping?.getPNForLID) {
    try {
      pnCandidate = await sock.signalRepository.lidMapping.getPNForLID(remoteJid);
    } catch (e) {}
  }

  if (pnCandidate) {
    phone = normalizePkPhoneNumber(String(pnCandidate).split('@')[0].split(':')[0]);
  }

  // 3. Look up active pending order specifically for this customer
  const orderData = await getPendingOrder(phone, remoteJid);

  // STRICT SEQUENCE CHECK #1: Must have an active order awaiting confirmation
  if (!orderData) {
    console.log(`ℹ️ [Auto-Reply] Ignored "${text}" from ${phone || remoteJid} - No active pending order awaiting confirmation.`);
    return;
  }

  // STRICT SEQUENCE CHECK #2: Status must be 'awaiting_confirmation'
  if (orderData.status !== 'awaiting_confirmation') {
    console.log(`ℹ️ [Auto-Reply] Ignored "${text}" from ${phone || remoteJid} - Order #${orderData.orderId} status is "${orderData.status}".`);
    return;
  }

  // STRICT SEQUENCE CHECK #3: Order must NOT have already been confirmed
  if (orderData.orderId && (await isOrderAlreadyConfirmed(orderData.orderId))) {
    console.log(`ℹ️ [Auto-Reply] Ignored "${text}" from ${phone || remoteJid} - Order #${orderData.orderId} was already confirmed previously.`);
    await markOrderConfirmed(orderData.orderId, phone || orderData.customerPhone, remoteJid);
    return;
  }

  // STRICT SEQUENCE CHECK #4: Confirmation window must be within 48 hours
  if (orderData.requestedAt && (Date.now() - orderData.requestedAt > 48 * 3600 * 1000)) {
    console.log(`ℹ️ [Auto-Reply] Ignored "${text}" from ${phone || remoteJid} - Confirmation window for Order #${orderData.orderId} expired (>48h).`);
    await markOrderConfirmed(orderData.orderId, phone || orderData.customerPhone, remoteJid);
    return;
  }

  // STRICT SEQUENCE CHECK #5: Avoid rapid repeat triggers
  const alreadyReplied = await hasAlreadyReplied(orderData.orderId, phone || orderData.customerPhone, remoteJid);
  if (alreadyReplied) {
    console.log(`ℹ️ [Auto-Reply] Skipped ${phone || remoteJid} - already replied to this confirmation.`);
    return;
  }

  console.log(`🤖 [Auto-Reply] Validated order confirmation for ${phone || remoteJid} (Order #${orderData.orderId}): "${text}"`);

  const greeting = orderData.customerName ? `Thank you, ${orderData.customerName}!` : 'Thank you!';
  const orderTitle = orderData.orderId ? `Order #${orderData.orderId}` : 'Your order';

  let detailsBlock = '';
  if (orderData.itemsSummary) {
    detailsBlock = `\n\n*Order Summary:*\n${orderData.itemsSummary}${orderData.priceText ? `\n*Total Payable (COD):* ${orderData.priceText}` : ''}`;
  } else if (orderData.priceText) {
    detailsBlock = `\n*Total Payable (COD):* ${orderData.priceText}`;
  }

  const replyText = `${greeting} Your *${orderTitle}* with Simkis Collection is now confirmed and being carefully packed for dispatch.${detailsBlock}\n\nWe will share your courier tracking details once dispatched (estimated delivery: 3–5 working days). Thank you for shopping with us!`;

  try {
    let sent = null;
    try {
      sent = await sock.sendMessage(remoteJid, { text: replyText });
    } catch (directErr) {
      console.warn(`⚠️ Direct send to ${remoteJid} failed (${directErr.message}), falling back to phone JID...`);
      const targetPhone = phone || orderData.customerPhone;
      if (targetPhone) {
        sent = await sock.sendMessage(`${targetPhone}@s.whatsapp.net`, { text: replyText });
      } else {
        throw directErr;
      }
    }

    if (sent?.key?.id && sent.message) {
      await saveStoredMessage(sent.key.id, sent.message);
    }

    // Immediately mark order as confirmed and delete all pending state for this order
    await markOrderConfirmed(orderData.orderId, phone || orderData.customerPhone, remoteJid);
    console.log(`✅ [Auto-Reply] Sent booking confirmation for Order #${orderData.orderId} to ${phone || remoteJid}`);
  } catch (err) {
    console.error(`❌ [Auto-Reply] Failed to dispatch auto-reply to ${phone || remoteJid}:`, err.message || err);
  }
}

function isValidWaVersion(v) {
  return Array.isArray(v) && v.length === 3 && v.every((n) => Number.isFinite(n) && n > 0);
}

function compareWaVersions(a, b) {
  for (let i = 0; i < 3; i++) {
    if ((a[i] || 0) !== (b[i] || 0)) return (a[i] || 0) - (b[i] || 0);
  }
  return 0;
}

let cachedWaVersion = null;
let cachedWaVersionAt = 0;
const WA_VERSION_CACHE_MS = 5 * 60 * 1000;

async function getWhatsAppVersion(forceRefresh = false) {
  if (!forceRefresh && cachedWaVersion && Date.now() - cachedWaVersionAt < WA_VERSION_CACHE_MS) {
    return cachedWaVersion;
  }

  let bestVersion = null;
  let source = 'fallback';

  // Prefer live WhatsApp Web client_revision directly from web.whatsapp.com/sw.js.
  // fetchLatestBaileysVersion() hits a static GitHub JSON that marks stale builds as isLatest=true,
  // which causes WhatsApp to reject handshakes with Connection Failure (code: 405).
  try {
    const live = await fetchLatestWaWebVersion({ timeout: 10000 });
    if (live?.isLatest && isValidWaVersion(live.version)) {
      bestVersion = live.version;
      source = 'live';
    } else if (live?.error) {
      console.warn('⚠️ fetchLatestWaWebVersion returned stale/error:', live.error?.message || live.error);
    }
  } catch (e) {
    console.warn('⚠️ fetchLatestWaWebVersion failed:', e.message);
  }

  if (!bestVersion) {
    try {
      const gh = await fetchLatestBaileysVersion({ timeout: 10000 });
      if (isValidWaVersion(gh?.version) && compareWaVersions(gh.version, FALLBACK_WA_VERSION) >= 0) {
        bestVersion = gh.version;
        source = 'baileys-github';
      } else if (isValidWaVersion(gh?.version)) {
        console.warn(`⚠️ Ignoring stale Baileys GitHub version v${gh.version.join('.')}`);
      }
    } catch (e) {
      console.warn('⚠️ fetchLatestBaileysVersion failed:', e.message);
    }
  }

  if (!bestVersion || compareWaVersions(bestVersion, FALLBACK_WA_VERSION) < 0) {
    bestVersion = FALLBACK_WA_VERSION;
    source = 'fallback-floor';
  }

  cachedWaVersion = bestVersion;
  cachedWaVersionAt = Date.now();
  currentWaVersion = bestVersion.join('.');
  console.log(`🌐 WA Web version: v${currentWaVersion} (${source})`);
  return bestVersion;
}

function scheduleReconnect(delayMs, forceVersionRefresh = false) {
  if (isShuttingDown) return;
  if (reconnectTimer) {
    clearTimeout(reconnectTimer);
    reconnectTimer = null;
  }
  reconnectTimer = setTimeout(() => {
    reconnectTimer = null;
    connectToWhatsApp(forceVersionRefresh);
  }, delayMs);
}

function closeSocket() {
  if (!sock) return;
  try {
    sock.ev.removeAllListeners('connection.update');
    sock.ev.removeAllListeners('creds.update');
    sock.ev.removeAllListeners('messages.upsert');
    sock.ev.removeAllListeners('messages.update');
    sock.ws?.removeAllListeners?.('CB:message');
    sock.ws?.removeAllListeners?.('CB:notification');
    sock.ws?.removeAllListeners?.('CB:receipt');
    sock.end(undefined);
  } catch (e) {}
  sock = null;
}

// Restore session from SESSION_DATA env var (for Render deployment)
function restoreSessionFromEnv() {
  const sessionData = process.env.SESSION_DATA;
  if (!sessionData) return;
  try {
    if (!fs.existsSync('baileys_auth')) fs.mkdirSync('baileys_auth', { recursive: true });
    const filesMap = JSON.parse(Buffer.from(sessionData, 'base64').toString('utf-8'));
    for (const [filename, content] of Object.entries(filesMap)) {
      fs.writeFileSync(`baileys_auth/${filename}`, content);
    }
    console.log('✅ Restored session from SESSION_DATA env var.');
  } catch (err) {
    console.error('⚠️ Failed to restore SESSION_DATA:', err.message);
  }
}

async function connectToWhatsApp(forceVersionRefresh = false) {
  if (isShuttingDown || isConnecting) return;
  isConnecting = true;
  socketReadyForPairing = false;
  if (reconnectTimer) {
    clearTimeout(reconnectTimer);
    reconnectTimer = null;
  }
  const epoch = ++socketEpoch;

  try {
    console.log(`⚡ Connecting to WhatsApp... (attempt ${reconnectAttempts + 1}/${MAX_RECONNECT_ATTEMPTS})`);

    closeSocket();

    let state, saveCreds;
    if (process.env.UPSTASH_REDIS_REST_URL && process.env.UPSTASH_REDIS_REST_TOKEN) {
      console.log('☁️ Connecting with cloud-persistent Upstash Redis session...');
      const redisAuth = await useRedisAuthState('simkis:auth');
      state = redisAuth.state;
      saveCreds = redisAuth.saveCreds;
    } else {
      if (reconnectAttempts === 0) restoreSessionFromEnv();
      const fileAuth = await useMultiFileAuthState('baileys_auth');
      state = fileAuth.state;
      saveCreds = fileAuth.saveCreds;
    }

    if (isShuttingDown || epoch !== socketEpoch) return;

    // Ensure registered is true if account credentials exist
    if (state.creds?.me) {
      state.creds.registered = true;
    }

    const version = await getWhatsAppVersion(forceVersionRefresh);
    if (isShuttingDown || epoch !== socketEpoch) return;

    const client = makeWASocket({
      version,
      auth: {
        creds: state.creds,
        keys: makeCacheableSignalKeyStore(state.keys),
      },
      browser: Browsers.ubuntu('Chrome'),
      markOnlineOnConnect: true,
      connectTimeoutMs: 60000,
      syncFullHistory: false,
      enableAutoSessionRecreation: true,
      enableRecentMessageCache: true,
      msgRetryCounterCache,
      getMessage: async (key) => {
        const found = (await getStoredMessage(key.id)) || undefined;
        console.log(`🔁 [Retry getMessage] jid=${key?.remoteJid} id=${key?.id} found=${Boolean(found)}`);
        return found;
      },
    });
    sock = client;

    client.ev.on('creds.update', (...args) => {
      if (epoch !== socketEpoch) return;
      return saveCreds(...args);
    });

    // Cache incoming messages to answer E2EE retry requests & handle automated customer replies
    client.ev.on('messages.upsert', async ({ messages, type }) => {
      if (epoch !== socketEpoch) return;
      for (const msg of messages) {
        if (msg.key?.id && msg.message) {
          await saveStoredMessage(msg.key.id, msg.message);
        }

        console.log(`📩 [messages.upsert] type=${type} fromMe=${msg.key?.fromMe} jid=${msg.key?.remoteJid}`);

        // Automatically handle positive confirmations from customers
        try {
          await handleIncomingAutoReply(msg);
        } catch (err) {
          console.error('⚠️ Error in auto-reply handler:', err.message || err);
        }
      }
    });

    client.ev.on('messages.update', async (updates) => {
      if (epoch !== socketEpoch) return;
      for (const update of updates) {
        if (update.update?.message) {
          console.log(`📩 [messages.update] fromMe=${update.key?.fromMe} jid=${update.key?.remoteJid}`);
          try {
            await handleIncomingAutoReply({ key: update.key, message: update.update.message });
          } catch (err) {
            console.error('⚠️ Error in messages.update auto-reply:', err.message || err);
          }
        }
      }
    });

    client.ev.on('connection.update', (update) => {
      if (epoch !== socketEpoch || isShuttingDown) return;
      const { connection, lastDisconnect, qr, isNewLogin } = update;

      if (qr) {
        currentQR = qr;
        socketReadyForPairing = true;
        reconnectAttempts = 0;
        console.log('\n📱 QR code ready! Open http://localhost:' + PORT + '/qr in your browser.');
      }

      if (isNewLogin) {
        console.log('🔐 Pair-success received — session credentials saved.');
      }

      if (connection === 'close') {
        const statusCode = lastDisconnect?.error?.output?.statusCode;
        lastDisconnectCode = statusCode ?? null;
        isConnected = false;
        currentPairingCode = null;
        socketReadyForPairing = false;
        isConnecting = false;

        if (statusCode === DisconnectReason.loggedOut) {
          console.log('⚠️ Logged out. Visit /reset or delete baileys_auth and restart.');
          return;
        }

        // After QR scan or pairing code, WA sends 515 (restartRequired).
        // Must reconnect immediately with saved creds — delays cause "Couldn't link device".
        if (statusCode === DisconnectReason.restartRequired) {
          console.log('🔄 Restart required after pairing — reconnecting immediately...');
          reconnectAttempts = 0;
          scheduleReconnect(500);
          return;
        }

        // Another instance took over the WA session (e.g., rolling deploy). Wait before reconnecting
        // so two containers never ping-pong and desync E2EE Signal keys.
        if (statusCode === DisconnectReason.connectionReplaced) {
          console.warn('⚠️ Session replaced elsewhere (code: 440). Waiting 60s before checking...');
          reconnectAttempts = 0;
          scheduleReconnect(60000);
          return;
        }

        const forceRefreshOnRetry = statusCode === 405;
        reconnectAttempts++;
        if (reconnectAttempts >= MAX_RECONNECT_ATTEMPTS) {
          console.log('❌ Max reconnect attempts reached. Waiting 60s...');
          reconnectAttempts = 0;
          scheduleReconnect(60000, forceRefreshOnRetry);
          return;
        }

        const delay = reconnectAttempts * 5000;
        console.log(`❌ Connection closed (code: ${statusCode}). Reconnecting in ${delay / 1000}s...`);
        scheduleReconnect(delay, forceRefreshOnRetry);
      } else if (connection === 'open') {
        console.log('✅ WHATSAPP CONNECTED & READY!');
        isConnected = true;
        lastDisconnectCode = null;
        currentQR = null;
        currentPairingCode = null;
        reconnectAttempts = 0;
        isConnecting = false;
        try {
          client.sendPresenceUpdate('available').catch(() => {});
          console.log('🟢 Initial presence set to AVAILABLE');
        } catch (e) {}

        // Replenish PreKeys only when WhatsApp server pool runs low (prevents Redis key bloat)
        setTimeout(async () => {
          if (epoch !== socketEpoch || !isConnected) return;
          try {
            if (client?.uploadPreKeysToServerIfRequired) {
              await client.uploadPreKeysToServerIfRequired();
              console.log('🔑 Checked/replenished server PreKeys cleanly.');
            }
          } catch (pkErr) {
            console.warn('⚠️ PreKey check warning:', pkErr.message || pkErr);
          }
        }, 2000);

        setTimeout(() => {
          if (epoch !== socketEpoch || !isConnected) return;
          if (client?.ev?.flush) {
            try {
              client.ev.flush();
              console.log('🧹 Flushed initial Baileys event buffer on connection open');
            } catch (e) {}
          }
        }, 1500);
      } else if (connection === 'connecting') {
        socketReadyForPairing = true;
      }
    });

    // Diagnostic frame listener to track all incoming WebSocket frames
    if (client?.ws) {
      client.ws.on('CB:message', (node) => {
        console.log(`📥 [RAW CB:message] id=${node.attrs?.id} from=${node.attrs?.from} type=${node.attrs?.type || 'chat'}`);
      });
      client.ws.on('CB:notification', (node) => {
        console.log(`📥 [RAW CB:notification] type=${node.attrs?.type} from=${node.attrs?.from}`);
      });
      client.ws.on('CB:receipt', (node) => {
        if (node.attrs?.type === 'retry' || node.attrs?.type === 'enc_rekey_retry') {
          console.log(
            `🔁 [RAW CB:receipt] type=${node.attrs?.type} id=${node.attrs?.id} from=${node.attrs?.from} recipient=${node.attrs?.recipient || '-'} participant=${node.attrs?.participant || '-'}`
          );
        }
      });
    }
  } catch (err) {
    console.error('❌ connectToWhatsApp setup failed:', err.message || err);
    reconnectAttempts++;
    const delay = reconnectAttempts >= MAX_RECONNECT_ATTEMPTS ? 60000 : reconnectAttempts * 5000;
    if (reconnectAttempts >= MAX_RECONNECT_ATTEMPTS) reconnectAttempts = 0;
    scheduleReconnect(delay, true);
  } finally {
    isConnecting = false;
  }
}

// Check PreKey pool every 60 minutes without unconditionally spamming Redis with new keys
setInterval(async () => {
  if (isConnected && sock?.uploadPreKeysToServerIfRequired) {
    try {
      await sock.uploadPreKeysToServerIfRequired();
    } catch (e) {}
  }
}, 60 * 60 * 1000);

// 60-second presence pulse to keep WhatsApp routing active to this linked device
setInterval(() => {
  if (isConnected && sock) {
    sock.sendPresenceUpdate('available').catch(() => {});
  }
}, 60000);

// Watchdog: Drain Baileys event buffer every 5s so offline catchup messages never stay trapped
setInterval(() => {
  if (isConnected && sock?.ev?.flush) {
    try {
      sock.ev.flush();
    } catch (e) {}
  }
}, 5000);

// Keep-alive heartbeat: ping external URL every 4 minutes when configured on Render
const PING_TARGET = (process.env.RENDER_EXTERNAL_URL || process.env.SELF_URL || '').trim();
if (PING_TARGET) {
  setInterval(async () => {
    try {
      await fetch(`${PING_TARGET.replace(/\/$/, '')}/ping`);
    } catch (err) {}
  }, 4 * 60 * 1000);
}

connectToWhatsApp();

// --- SERVER-SIDE QR IMAGE (proper binary-accurate rendering) ---
app.get('/qr-image', async (req, res) => {
  if (!currentQR) {
    return res.status(404).send('No QR available');
  }
  try {
    const qrBuffer = await QRCode.toBuffer(currentQR, {
      type: 'png',
      width: 400,
      margin: 2,
      errorCorrectionLevel: 'M',
    });
    res.set('Content-Type', 'image/png');
    res.set('Cache-Control', 'no-store');
    res.send(qrBuffer);
  } catch (err) {
    res.status(500).send('Error generating QR');
  }
});

// --- QR STATUS ---
app.get('/qr-status', (req, res) => {
  res.json({ connected: isConnected, hasQR: !!currentQR });
});

// --- QR PAGE (uses server-side generated QR image) ---
app.get('/qr', (req, res) => {
  res.send(`<!DOCTYPE html>
<html><head><title>Simkis Collection — Scan QR</title><meta name="viewport" content="width=device-width, initial-scale=1.0"></head>
<body style="display:flex;flex-direction:column;justify-content:center;align-items:center;min-height:100vh;margin:0;background:#0d1117;color:#fff;font-family:sans-serif;text-align:center;padding:20px;">
  <div id="c" style="display:flex;flex-direction:column;align-items:center;">
    <h1>Simkis Collection — WhatsApp Link</h1>
    <p style="color:#8b949e;margin-bottom:20px;">WhatsApp ➔ Settings ➔ Linked Devices ➔ Link a Device</p>
    <div style="background:#fff;padding:16px;border-radius:16px;">
      <img id="qi" src="/qr-image" style="width:350px;height:350px;border-radius:8px;display:none;" />
      <div id="ld" style="width:350px;height:350px;display:flex;justify-content:center;align-items:center;color:#333;font-weight:bold;">⏳ Waiting for QR...</div>
    </div>
    <p id="st" style="color:#58a6ff;margin-top:20px;">Refreshing automatically...</p>
  </div>
  <script>
    async function u() {
      try {
        const r = await fetch('/qr-status');
        const d = await r.json();
        if (d.connected) {
          document.getElementById('c').innerHTML = '<h1 style="color:#2ea44f;">✅ Connected!</h1><p><a href="/export-session" style="color:#58a6ff;">Export session for Render</a></p>';
          return;
        }
        if (d.hasQR) {
          const img = document.getElementById('qi');
          img.src = '/qr-image?' + Date.now();
          img.style.display = 'block';
          document.getElementById('ld').style.display = 'none';
          document.getElementById('st').innerText = '⚡ QR ready! Scan NOW with your phone camera.';
        }
      } catch(e){}
    }
    u(); setInterval(u, 3000);
  </script>
</body></html>`);
});

// --- PAIRING CODE ---
app.get('/request-code', async (req, res) => {
  try {
    const phone = req.query.phone || DEFAULT_BUSINESS_PHONE;
    const cleanPhone = phone.replace(/[^0-9]/g, '');
    if (isConnected) return res.json({ connected: true });
    if (!sock) return res.status(500).json({ error: 'Socket not ready yet.' });
    if (sock.authState.creds.registered) {
      return res.status(400).json({ error: 'Already registered. Visit /reset to pair again.' });
    }

    // Baileys requires the socket to be connected before requesting a pairing code.
    if (!socketReadyForPairing) {
      await new Promise((resolve, reject) => {
        const timeout = setTimeout(() => reject(new Error('Socket not ready after 30s')), 30000);
        const check = setInterval(() => {
          if (socketReadyForPairing) {
            clearInterval(check);
            clearTimeout(timeout);
            resolve();
          }
        }, 500);
      });
    }

    const code = await sock.requestPairingCode(cleanPhone);
    currentPairingCode = code;
    console.log(`🔑 Pairing code for ${cleanPhone}: ${code}`);
    return res.json({ success: true, phone: cleanPhone, pairingCode: code });
  } catch (err) {
    console.error('Pairing code error:', err.message);
    return res.status(500).json({ error: 'Failed to get code', details: err.message });
  }
});

// --- PAIR PAGE ---
app.get('/pair', (req, res) => {
  res.send(`<!DOCTYPE html>
<html><head><title>Simkis Collection — Link WhatsApp</title><meta name="viewport" content="width=device-width, initial-scale=1.0"></head>
<body style="display:flex;flex-direction:column;justify-content:center;align-items:center;min-height:100vh;margin:0;background:#0d1117;color:#fff;font-family:sans-serif;text-align:center;padding:20px;">
  <div id="c" style="max-width:450px;width:100%;">
    <h1>Simkis Collection — Link WhatsApp</h1>
    <p style="color:#8b949e;margin-bottom:25px;">Link WhatsApp Business using an 8-digit code</p>
    <div style="background:#161b22;border:1px solid #30363d;padding:24px;border-radius:16px;">
      <div id="i">
        <label style="display:block;text-align:left;font-weight:bold;margin-bottom:8px;color:#c9d1d9;">Phone (with country code):</label>
        <input type="text" id="phone" value="${DEFAULT_BUSINESS_PHONE}" style="width:100%;padding:12px;border-radius:8px;border:1px solid #30363d;background:#0d1117;color:#fff;font-size:16px;box-sizing:border-box;margin-bottom:16px;"/>
        <button onclick="g()" id="btn" style="width:100%;padding:14px;background:#2ea44f;color:#fff;font-size:16px;font-weight:bold;border:none;border-radius:8px;cursor:pointer;">Get 8-Digit Code 🔑</button>
      </div>
      <div id="cs" style="display:none;margin-top:20px;">
        <p style="color:#8b949e;">Enter this code on your phone:</p>
        <div id="cd" style="font-size:36px;font-weight:bold;letter-spacing:6px;color:#58a6ff;background:#0d1117;padding:16px;border-radius:12px;border:2px dashed #58a6ff;"></div>
        <ol style="text-align:left;color:#8b949e;font-size:13px;margin-top:20px;padding-left:20px;line-height:1.8;">
          <li>Open <b>WhatsApp Business</b></li>
          <li><b>Settings ➔ Linked Devices ➔ Link a Device</b></li>
          <li>Tap <b>"Link with phone number instead"</b></li>
          <li>Type the code above</li>
        </ol>
      </div>
    </div>
    <p id="st" style="color:#58a6ff;margin-top:20px;font-size:14px;"></p>
  </div>
  <script>
    async function g(){
      const p=document.getElementById('phone').value;
      const s=document.getElementById('st');
      document.getElementById('btn').disabled=true;
      s.innerText='⏳ Requesting code...';
      try{
        const r=await fetch('/request-code?phone='+encodeURIComponent(p));
        const d=await r.json();
        if(d.connected){document.getElementById('c').innerHTML='<h1 style="color:#2ea44f;">✅ Connected!</h1>';return}
        if(d.pairingCode){
          document.getElementById('i').style.display='none';
          document.getElementById('cs').style.display='block';
          document.getElementById('cd').innerText=d.pairingCode;
          s.innerText='⚡ Enter this on your phone now!';
        }else{s.innerText='❌ '+(d.error||'Failed');document.getElementById('btn').disabled=false}
      }catch(e){s.innerText='❌ Server error';document.getElementById('btn').disabled=false}
    }
    setInterval(async()=>{try{const r=await fetch('/health');const d=await r.json();if(d.whatsappConnected)document.getElementById('c').innerHTML='<h1 style="color:#2ea44f;">✅ Connected!</h1><p style="color:#8b949e;"><a href="/export-session" style="color:#58a6ff;">Export session for Render</a></p>'}catch(e){}},3000);
  </script>
</body></html>`);
});

// --- EXPORT SESSION ---
app.get('/export-session', (req, res) => {
  try {
    if (!fs.existsSync('baileys_auth/creds.json')) {
      return res.status(400).send('<html><body style="background:#0d1117;color:#fff;font-family:sans-serif;text-align:center;padding:50px;"><h2 style="color:#f85149;">❌ No session found!</h2><p>Link WhatsApp first at <a href="/pair" style="color:#58a6ff;">/pair</a></p></body></html>');
    }
    const files = fs.readdirSync('baileys_auth');
    const filesMap = {};
    for (const f of files) { const p = `baileys_auth/${f}`; if (fs.statSync(p).isFile()) filesMap[f] = fs.readFileSync(p, 'utf-8'); }
    const b64 = Buffer.from(JSON.stringify(filesMap)).toString('base64');
    res.send(`<!DOCTYPE html><html><body style="display:flex;flex-direction:column;align-items:center;justify-content:center;min-height:100vh;margin:0;background:#0d1117;color:#fff;font-family:sans-serif;padding:20px;"><div style="max-width:600px;width:100%;background:#161b22;border:1px solid #30363d;padding:24px;border-radius:16px;"><h1 style="color:#2ea44f;">✅ Session Ready!</h1><p style="color:#8b949e;">Copy &amp; paste as <b>SESSION_DATA</b> in Render env vars:</p><textarea id="s" readonly style="width:100%;height:140px;background:#0d1117;color:#58a6ff;border:1px solid #30363d;border-radius:8px;padding:12px;font-family:monospace;font-size:11px;box-sizing:border-box;">${b64}</textarea><button onclick="document.getElementById('s').select();document.execCommand('copy');document.getElementById('m').style.display='block'" style="width:100%;margin-top:16px;padding:14px;background:#2ea44f;color:#fff;font-size:16px;font-weight:bold;border:none;border-radius:8px;cursor:pointer;">📋 Copy</button><p id="m" style="color:#79c0ff;margin-top:10px;display:none;">Copied!</p></div></body></html>`);
  } catch (err) { res.status(500).send('Error: ' + err.message); }
});

// --- RESET ---
app.get('/reset', async (req, res) => {
  try {
    if (reconnectTimer) {
      clearTimeout(reconnectTimer);
      reconnectTimer = null;
    }
    socketEpoch++;
    isConnected = false; currentQR = null; currentPairingCode = null; reconnectAttempts = 0;
    isConnecting = false; socketReadyForPairing = false; lastDisconnectCode = null;
    closeSocket();
    if (fs.existsSync('baileys_auth')) fs.rmSync('baileys_auth', { recursive: true, force: true });
    if (process.env.UPSTASH_REDIS_REST_URL && process.env.UPSTASH_REDIS_REST_TOKEN) {
      try {
        const { clearSession } = await useRedisAuthState('simkis:auth');
        await clearSession();
      } catch (e) {
        console.error('⚠️ /reset Redis clear error:', e?.message || e);
      }
    }
    connectToWhatsApp(true);
    res.send('<html><body style="background:#0d1117;color:#fff;font-family:sans-serif;text-align:center;padding:50px;"><h1>🧹 Reset done!</h1><p><a href="/pair" style="color:#58a6ff;">Get pairing code</a> or <a href="/qr" style="color:#58a6ff;">scan QR</a></p></body></html>');
  } catch (err) { res.status(500).send('Error: ' + err.message); }
});

// --- HEALTH, PING & LOGS ---
app.get('/health', (req, res) => {
  res.json({
    status: 'ok',
    whatsappConnected: isConnected,
    waVersion: currentWaVersion,
    lastDisconnectCode,
    uptimeSeconds: Math.floor(process.uptime()),
    timestamp: new Date().toISOString(),
  });
});
app.get('/ping', (req, res) => res.send('PONG'));
app.get('/prekeys', async (req, res) => {
  if (!sock || !isConnected) return res.status(503).json({ error: 'WhatsApp not connected' });
  try {
    let uploaded = false;
    if (req.query.upload === 'true' && sock.uploadPreKeys) {
      await sock.uploadPreKeys(50);
      uploaded = true;
    } else if (sock.uploadPreKeysToServerIfRequired) {
      await sock.uploadPreKeysToServerIfRequired();
    }
    return res.json({ success: true, uploaded, timestamp: new Date().toISOString() });
  } catch (err) {
    return res.status(500).json({ error: err.message });
  }
});
app.get('/logs', (req, res) => {
  res.json({
    status: 'ok',
    whatsappConnected: isConnected,
    waVersion: currentWaVersion,
    lastDisconnectCode,
    totalLogs: recentLogs.length,
    logs: recentLogs.slice(-100),
  });
});

// --- SIMULATE AUTO-REPLY (Testing endpoint) ---
app.post('/simulate-reply', async (req, res) => {
  try {
    const { phone, text } = req.body;
    const cleanPhone = normalizePkPhoneNumber(phone || DEFAULT_BUSINESS_PHONE);
    console.log(`🧪 [Simulation] Simulating incoming reply from ${cleanPhone}: "${text || 'yes'}"`);
    await handleIncomingAutoReply({
      key: {
        remoteJid: `${cleanPhone}@s.whatsapp.net`,
        fromMe: false,
        id: `sim_${Date.now()}`,
      },
      message: {
        conversation: text || 'yes',
      },
    });
    return res.json({ success: true, simulatedFor: cleanPhone, text: text || 'yes' });
  } catch (err) {
    return res.status(500).json({ error: err.message });
  }
});

// --- SEND MESSAGE ---
app.post('/send-message', async (req, res) => {
  try {
    const authHeader = req.headers['authorization'];
    const { secret, recipientPhone, message, orderData } = req.body;
    if (authHeader !== `Bearer ${API_SECRET}` && secret !== API_SECRET) return res.status(401).json({ error: 'Unauthorized' });
    if (!recipientPhone || !message) return res.status(400).json({ error: 'Missing recipientPhone or message' });
    if (!isConnected || !sock) return res.status(503).json({ error: 'WhatsApp not connected' });

    const ph = normalizePkPhoneNumber(recipientPhone);
    const sent = await sock.sendMessage(`${ph}@s.whatsapp.net`, { text: message });
    if (sent?.key?.id && sent.message) {
      await saveStoredMessage(sent.key.id, sent.message);
    }
    console.log(`✉️ Sent to ${ph}`);

    // If orderData is provided with an orderId, save it with awaiting_confirmation status
    if (orderData && orderData.orderId) {
      await savePendingOrder(ph, sent?.key?.remoteJid, orderData);
      console.log(`📦 Saved pending confirmation request for Order #${orderData.orderId} (${ph})`);
    }

    return res.json({ success: true, deliveredTo: ph });
  } catch (error) {
    console.error('❌ Send error:', error);
    return res.status(500).json({ error: 'Failed', details: error.message });
  }
});


// --- CLEAR PENDING ORDER ---
app.post('/clear-pending-order', async (req, res) => {
  try {
    const authHeader = req.headers['authorization'];
    const { secret, recipientPhone, orderId } = req.body;
    if (authHeader !== `Bearer ${API_SECRET}` && secret !== API_SECRET) return res.status(401).json({ error: 'Unauthorized' });

    const ph = normalizePkPhoneNumber(recipientPhone);
    await clearPendingOrder(ph, orderId);
    console.log(`🧹 Cleared pending confirmation for Order #${orderId || ''} (${ph})`);
    return res.json({ success: true, clearedFor: ph, orderId });
  } catch (err) {
    return res.status(500).json({ error: err.message });
  }
});

// The storefront keeps order notifications in Neon. Poll only when explicitly
// configured, so a local service never accidentally contacts production.
const storefrontUrl = process.env.STOREFRONT_URL;
let pollingOutbox = false;
async function pollOutbox() {
  if (!storefrontUrl || pollingOutbox) return;
  pollingOutbox = true;
  try {
    const response = await fetch(`${storefrontUrl.replace(/\/$/, '')}/api/whatsapp-jobs`, {
      method: 'POST',
      headers: { Authorization: `Bearer ${API_SECRET}` },
      signal: AbortSignal.timeout(60000),
    });
    if (!response.ok) console.warn(`WhatsApp outbox poll returned ${response.status}`);
  } catch (error) {
    console.warn('WhatsApp outbox poll failed:', error.message);
  } finally {
    pollingOutbox = false;
  }
}
if (storefrontUrl) {
  setInterval(pollOutbox, 60000);
  void pollOutbox();
}

const server = app.listen(PORT, () => console.log(`🚀 WhatsApp Service on port ${PORT}`));

function shutdown(signal) {
  if (isShuttingDown) return;
  isShuttingDown = true;
  console.log(`🛑 Received ${signal}, shutting down cleanly...`);
  if (reconnectTimer) {
    clearTimeout(reconnectTimer);
    reconnectTimer = null;
  }
  socketEpoch++;
  closeSocket();
  server.close(() => process.exit(0));
  setTimeout(() => process.exit(0), 3000).unref();
}

process.on('SIGTERM', () => shutdown('SIGTERM'));
process.on('SIGINT', () => shutdown('SIGINT'));
