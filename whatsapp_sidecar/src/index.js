import crypto from 'node:crypto';
import express from 'express';
import fs from 'node:fs';
import path from 'node:path';
import QRCode from 'qrcode';
import pkg from 'whatsapp-web.js';

const { Client, LocalAuth, Buttons } = pkg;

const PORT = Number(process.env.PORT || 3000);
const SHARED_SECRET = process.env.SHARED_SECRET;
// Divi API base URL, e.g. https://xxxx.execute-api.us-east-2.amazonaws.com (GO_BACKEND_URL is the old name).
const BACKEND_URL = process.env.BACKEND_URL || process.env.GO_BACKEND_URL;
const SESSION_PATH = process.env.SESSION_PATH || '/data/wa-session';
const INBOUND_PATH = process.env.INBOUND_PATH || '/v1/group-bot/whatsapp';
// Group expense splitting is enabled by default. Set ALLOW_GROUPS=false only to
// temporarily pause group traffic without unlinking the WhatsApp account.
const ALLOW_GROUPS = String(process.env.ALLOW_GROUPS || 'true').toLowerCase() === 'true';
// whatsapp-web.js interactive messages are deprecated by WhatsApp Web and may
// stop working at any time. Enable this only to test native-looking buttons;
// every failed attempt falls back to the numbered text menu automatically.
const ENABLE_INTERACTIVE_MENUS = String(process.env.WAWEB_INTERACTIVE_MENUS || 'false').toLowerCase() === 'true';
const QR_MAX_RETRIES = Math.max(1, Number.parseInt(process.env.QR_MAX_RETRIES || '1', 10) || 1);
const INBOUND_CHAT_JIDS_PATH = path.join(SESSION_PATH, 'inbound-chat-jids.json');

if (!SHARED_SECRET) {
  console.error('FATAL: SHARED_SECRET is required');
  process.exit(1);
}
if (!BACKEND_URL) {
  console.error('FATAL: BACKEND_URL is required');
  process.exit(1);
}

// Railway restarts can leave Chromium's singleton files in the persistent
// LocalAuth profile. They are process locks, not WhatsApp credentials; keeping
// them makes Chromium believe a browser is still running on another host.
clearStaleChromiumLocks();

const client = new Client({
  authStrategy: new LocalAuth({ dataPath: SESSION_PATH }),
  // Avoid endless QR regeneration while an account is in WhatsApp's cooldown.
  // After this limit the process stays up, but a manual Railway redeploy is
  // required before another QR can be requested.
  qrMaxRetries: QR_MAX_RETRIES,
  puppeteer: {
    headless: true,
    args: [
      '--no-sandbox',
      '--disable-setuid-sandbox',
      '--disable-dev-shm-usage',
      '--disable-accelerated-2d-canvas',
      '--no-first-run',
      '--no-zygote',
      '--disable-gpu',
    ],
    executablePath: process.env.PUPPETEER_EXECUTABLE_PATH || undefined,
  },
});

let isReady = false;
let pendingQR = null;
let linkingPaused = false;
// WhatsApp may identify private chats by phone (`@c.us`) or by a Linked ID
// (`@lid`). Persist the real JID on the Railway volume so direct debt
// reminders still work after a sidecar restart.
const inboundChatJIDs = loadInboundChatJIDs();
// Map outgoing bot message IDs to their full text. WhatsApp replies often
// expose only a short preview of the quoted message, so this lets the backend
// resolve the exact menu that a person selected.
const outboundMenuContexts = new Map();

client.on('qr', (qr) => {
  linkingPaused = false;
  pendingQR = qr;
  console.log('WhatsApp QR available at the protected /qr endpoint.');
});

client.on('authenticated', () => {
  console.log('WhatsApp authenticated; session persisted to', SESSION_PATH);
});

client.on('auth_failure', (msg) => {
  console.error('Auth failure:', msg);
});

client.on('ready', () => {
  isReady = true;
  pendingQR = null;
  console.log('WhatsApp client ready');
});

client.on('disconnected', (reason) => {
  isReady = false;
  pendingQR = null;
  linkingPaused = reason === 'Max qrcode retries reached';
  console.error('WhatsApp client disconnected:', reason);
});

client.on('message', async (msg) => {
  try {
    if (msg.fromMe) return;
    if (msg.from === 'status@broadcast') return;

    const isGroup = msg.from.endsWith('@g.us');
    if (isGroup && !ALLOW_GROUPS) return;

    const chatId = jidToRawID(msg.from);
    if (!isNumericWhatsAppID(chatId)) {
      console.warn('Cannot parse chat id from', msg.from);
      return;
    }

    const senderJid = isGroup ? msg.author : msg.from;
    const senderId = jidToRawID(senderJid);
    if (!isNumericWhatsAppID(senderId)) {
      console.warn('Cannot parse sender id from', senderJid);
      return;
    }

    rememberInboundChat(chatId, isGroup ? 'group' : 'private', msg.from);
    if (!isGroup) {
      rememberInboundChat(senderId, 'private', senderJid);
    }

    let displayName = senderId;
    try {
      const contact = await msg.getContact();
      displayName = contact.pushname || contact.name || contact.number || senderId;
    } catch (e) {
      console.warn('Could not fetch contact for', msg.from, e.message);
    }

    const interactiveID = getInteractiveID(msg);
    const replyContext = isGroup ? await getBotReplyContext(msg) : { isReplyToClient: false, quotedText: '' };
    const isMentioned = isGroup && (
      await messageMentionsClient(msg) || replyContext.isReplyToClient
    );
    const inboundText = normalizeInboundText(msg.body || '', isMentioned);

    const payload = {
      chat_id: chatId,
      raw_jid: msg.from,
      chat_type: isGroup ? 'group' : 'private',
      // The group name is cosmetic. Avoid calling getChat() here: some
      // WhatsApp Web builds reject that metadata request for a fresh group,
      // while message handling itself remains perfectly valid.
      chat_name: '',
      sender_id: senderId,
      sender_jid: senderJid,
      from_name: displayName,
      text: inboundText,
      quoted_text: replyContext.quotedText,
      interactive_id: interactiveID,
      is_mentioned: isMentioned,
      message_id: msg.id?._serialized || '',
      timestamp: msg.timestamp || Math.floor(Date.now() / 1000),
    };

    // Intentionally log interaction metadata only. Message text never belongs
    // in Railway logs because it can contain private expense information.
    console.log('Inbound WhatsApp message:', {
      messageId: payload.message_id,
      chatId: payload.chat_id,
      chatType: payload.chat_type,
      senderId: payload.sender_id,
      mentioned: payload.is_mentioned,
      replyToBot: replyContext.isReplyToClient,
      hasQuote: Boolean(payload.quoted_text),
      interactive: Boolean(payload.interactive_id),
      textLength: payload.text.length,
    });
    // The API answers in the response body; the sidecar writes it back to the same chat.
    const reply = await postToBackend(payload);
    if (reply) await client.sendMessage(msg.from, stripHtmlForWhatsApp(reply));
  } catch (e) {
    console.error('Error handling inbound message:', e);
  }
});

async function postToBackend(payload) {
  const body = JSON.stringify(payload);
  const sig = crypto.createHmac('sha256', SHARED_SECRET).update(body).digest('hex');
  const url = BACKEND_URL.replace(/\/$/, '') + INBOUND_PATH;

  try {
    const res = await fetch(url, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        'X-Webhook-Signature': sig,
      },
      body,
    });
    if (!res.ok) {
      const text = await res.text().catch(() => '');
      console.error('Backend returned', res.status, text);
      return '';
    }
    const data = await res.json().catch(() => ({}));
    return typeof data.reply === 'string' ? data.reply : '';
  } catch (e) {
    console.error('Failed to POST to backend:', e.message);
    return '';
  }
}

const app = express();
app.use(express.json({ limit: '256kb' }));

app.get('/health', (_req, res) => {
  res.json({ ok: true, ready: isReady, linkingPaused });
});

// The QR grants a new device access to the linked WhatsApp account. Keep it
// private: browsers prompt for HTTP Basic credentials, avoiding a secret in a
// URL, history, or Railway logs. User: splitbot; password: SHARED_SECRET.
app.get('/qr', requireQRAuth, async (_req, res) => {
  if (!pendingQR) {
    if (linkingPaused) {
      return res.status(429).json({
        ok: false,
        error: 'QR retry limit reached; wait for WhatsApp cooldown, then redeploy to request a new QR',
      });
    }
    return res.status(isReady ? 410 : 404).json({
      ok: false,
      error: isReady ? 'no QR pending; WhatsApp is already linked' : 'QR not available yet',
    });
  }

  try {
    const svg = await QRCode.toString(pendingQR, {
      type: 'svg',
      errorCorrectionLevel: 'M',
      margin: 2,
      color: { dark: '#111827', light: '#ffffff' },
    });
    res.set({
      'Cache-Control': 'no-store, no-cache, must-revalidate, private',
      Pragma: 'no-cache',
      'Referrer-Policy': 'no-referrer',
    });
    res.type('image/svg+xml').send(svg);
  } catch (error) {
    console.error('Failed to render WhatsApp QR:', error);
    res.status(500).json({ ok: false, error: 'could not render QR' });
  }
});

app.post('/send', async (req, res) => {
  const auth = req.headers.authorization || '';
  if (auth !== `Bearer ${SHARED_SECRET}`) {
    return res.status(401).json({ ok: false, error: 'unauthorized' });
  }
  if (!isReady) {
    return res.status(503).json({ ok: false, error: 'client not ready' });
  }

  const { chat_id, chat_type, text, interactive } = req.body || {};
  if (!chat_id || !text) {
    return res.status(400).json({ ok: false, error: 'missing chat_id or text' });
  }

  const jid = chat_type === 'group'
    ? `${chat_id}@g.us`
    : inboundChatJIDs.get(chatKey(chat_id, 'private')) ?? `${chat_id}@c.us`;

  try {
    const sanitized = stripHtmlForWhatsApp(String(text));
    const result = await sendBotMessage(jid, sanitized, interactive);
    const sentMessage = result.sentMessage;
    rememberOutboundBotContext(sentMessage, sanitized);
    res.json({ ok: true, interactive: result.interactive, fallback: result.fallback });
  } catch (e) {
    console.error('Send failed:', e);
    res.status(500).json({ ok: false, error: e.message });
  }
});

async function sendBotMessage(jid, text, interactive) {
  const buttons = interactiveButtons(interactive);
  if (!ENABLE_INTERACTIVE_MENUS || !buttons) {
    return { sentMessage: await client.sendMessage(jid, text), interactive: false, fallback: false };
  }

  try {
    if (typeof Buttons !== 'function') {
      throw new Error('Buttons constructor is unavailable in this whatsapp-web.js build');
    }
    const interactiveMessage = new Buttons(text, buttons, '', '');
    const sentMessage = await client.sendMessage(jid, interactiveMessage);
    console.log('Sent experimental WhatsApp buttons:', { kind: interactive.kind, count: buttons.length });
    return { sentMessage, interactive: true, fallback: false };
  } catch (error) {
    console.warn('Interactive menu failed; sending numbered fallback:', error.message);
    return { sentMessage: await client.sendMessage(jid, text), interactive: false, fallback: true };
  }
}

function interactiveButtons(interactive) {
  if (!interactive || !Array.isArray(interactive.options)) return null;

  let options = interactive.options;
  if (interactive.kind === 'main_menu' && options.length > 3) {
    options = [
      options[0],
      options[1],
      { id: 'menu:mas_opciones', title: '➡️ Más opciones' },
    ];
  }
  if (options.length === 0 || options.length > 3) return null;

  return options.map((option) => ({
    id: String(option.id || ''),
    body: String(option.title || '').slice(0, 20),
  })).filter((option) => option.id && option.body);
}

function stripHtmlForWhatsApp(text) {
  return text
    .replace(/<b>(.*?)<\/b>/g, '*$1*')
    .replace(/<i>(.*?)<\/i>/g, '_$1_')
    .replace(/<code>(.*?)<\/code>/g, '`$1`')
    .replace(/<[^>]+>/g, '')
    .replace(/&amp;/g, '&')
    .replace(/&lt;/g, '<')
    .replace(/&gt;/g, '>');
}

function getInteractiveID(msg) {
  // whatsapp-web.js has exposed these fields under different names across
  // WhatsApp Web versions. Keep the extraction defensive so a normal text
  // message can never be interpreted as a bot action.
  const candidates = [
    msg.selectedRowId,
    msg.selectedButtonId,
    msg.rawData?.selectedRowId,
    msg.rawData?.selectedButtonId,
    msg.rawData?.listResponseMessage?.singleSelectReply?.selectedRowId,
    msg.rawData?.buttonsResponseMessage?.selectedButtonId,
  ];
  return candidates.find((value) => typeof value === 'string' && value.length > 0) || '';
}

// WhatsApp Web serializes a visible @Splitter mention as the account's
// internal numeric identifier (often an @lid). The number is transport data,
// not part of what the person said, so remove it before the bot parses a
// description or amount.
function normalizeInboundText(text, isMentioned) {
  let normalized = String(text || '');
  const ownRawID = jidToRawID(client.info?.wid?._serialized);
  if (ownRawID) {
    const ownMention = new RegExp(`(^|\\s)@${escapeRegex(ownRawID)}(?=\\s|$)`, 'g');
    normalized = normalized.replace(ownMention, '$1');
  }

  // Some WhatsApp builds expose the linked-device identifier in the message
  // body even when client.info has the phone JID. Once the sidecar has already
  // established that Splitter was mentioned, a leading numeric @mention is
  // safely the bot mention rather than user content.
  if (isMentioned) {
    normalized = normalized.replace(/^\s*@\d+(?=\s|$)\s*/, '');
  }
  return normalized.trim();
}

function escapeRegex(value) {
  return String(value || '').replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
}

async function messageMentionsClient(msg) {
  const ownJid = client.info?.wid?._serialized;
  if (!ownJid) return false;

  if (Array.isArray(msg.mentionedIds)
    && msg.mentionedIds.some((mentionedJid) => sameWhatsAppIdentity(mentionedJid, ownJid))) {
    return true;
  }

  // Depending on the current WhatsApp Web build, mentionedIds may be absent
  // even though the message is a real @mention. getMentions() resolves the
  // same data through the library's supported API.
  try {
    const mentions = await msg.getMentions();
    return mentions.some((contact) => sameWhatsAppIdentity(contact?.id?._serialized || contact?.number, ownJid));
  } catch (error) {
    console.warn('Could not resolve message mentions:', error.message);
    return false;
  }
}

// A reply to a Splitter message is an intentional bot interaction too. This
// includes the numbered menu fallback as well as ordinary flow prompts such
// as "¿Cuál es la descripción del gasto?".
async function getBotReplyContext(msg) {
  const ownJid = client.info?.wid?._serialized;
  // TEMP diagnostic: log only field names and booleans (no text, no ids) so we
  // can see which field this WhatsApp Web build uses for quoted replies.
  if (msg.from?.endsWith('@g.us')) {
    console.log('Quote diagnostic:', {
      hasQuotedMsgType: typeof msg.hasQuotedMsg,
      hasQuotedMsg: Boolean(msg.hasQuotedMsg),
      dataQuoteKeys: Object.keys(msg._data || {}).filter((k) => /quot|context|stanza|reply|parent/i.test(k)),
    });
  }
  // Group replies identify their quoted message author separately from the
  // group chat (`from`). Different WhatsApp Web builds expose either the
  // public flag or the underlying quoted stanza ID.
  if (!ownJid || (!msg.hasQuotedMsg && !msg._data?.quotedStanzaID)) {
    return { isReplyToClient: false, quotedText: '' };
  }

  // Read the local context first. getQuotedMessage() is intermittently
  // unavailable for older messages even when WhatsApp gives us the quoted
  // stanza ID, and a reply to our own sent message is still deliberate input.
  const savedContext = findOutboundBotContext(msg);

  try {
    const quoted = await msg.getQuotedMessage();
    // `fromMe` is the most reliable signal for a quoted outbound message.
    // In groups, recent WhatsApp Web builds can expose the group JID in
    // `author`/`from`, which makes an identity comparison alone insufficient.
    const isReplyToClient = quoted?.fromMe === true
      || sameWhatsAppIdentity(quoted?.author || quoted?.from, ownJid);
    const context = savedContext || findOutboundBotContext(msg, quoted);
    const quotedText = context || String(quoted?.body || '');
    console.log('Quoted message context:', {
      saved: Boolean(context),
      quotedTextLength: quotedText.length,
      botReply: isReplyToClient,
    });
    return {
      isReplyToClient: isReplyToClient || Boolean(context),
      // Some group replies expose the quoted author as the group JID, so the
      // identity check above can be inconclusive. Forward the quoted body in
      // either case; the Go backend only recognizes its own fixed menu text
      // before it performs an action.
      quotedText,
    };
  } catch (error) {
    console.warn('Could not resolve quoted message:', error.message);
    return {
      isReplyToClient: Boolean(savedContext),
      quotedText: savedContext,
    };
  }
}

function rememberOutboundBotContext(message, text) {
  for (const id of messageIDCandidates(message)) {
    outboundMenuContexts.set(id, { text, storedAt: Date.now() });
  }

  // Keep the sidecar bounded during a long-running Railway deployment.
  const oldestAllowed = Date.now() - (24 * 60 * 60 * 1000);
  for (const [id, context] of outboundMenuContexts) {
    if (context.storedAt < oldestAllowed) outboundMenuContexts.delete(id);
  }

  // A WhatsApp deployment normally handles a small number of conversations,
  // but keep this cache bounded even if it sends many reminders in one day.
  while (outboundMenuContexts.size > 1000) {
    const oldestID = outboundMenuContexts.keys().next().value;
    if (!oldestID) break;
    outboundMenuContexts.delete(oldestID);
  }
}

function findOutboundBotContext(inboundMessage, quotedMessage) {
  const candidates = [
    inboundMessage?._data?.quotedStanzaID,
    inboundMessage?._data?.quotedMsgId,
    ...messageIDCandidates(quotedMessage),
  ].filter((id) => typeof id === 'string' && id.length > 0);

  for (const id of candidates) {
    const context = outboundMenuContexts.get(id);
    if (context) return context.text;
  }
  return '';
}

function messageIDCandidates(message) {
  const serialized = message?.id?._serialized;
  const stanzaID = message?.id?.id;
  return [serialized, stanzaID].filter((id) => typeof id === 'string' && id.length > 0);
}

function sameWhatsAppIdentity(left, right) {
  const leftRaw = jidToRawID(left);
  const rightRaw = jidToRawID(right);
  return left === right || (leftRaw !== '' && leftRaw === rightRaw);
}

function chatKey(chatId, chatType) {
  return `${chatType}:${chatId}`;
}

function jidToRawID(jid) {
  // Device-qualified JIDs can look like 54911...:17@c.us while an @mention
  // contains 54911...@c.us. The device suffix is not part of the identity.
  return String(jid || '').replace(/@(c\.us|g\.us|lid)$/, '').split(':')[0];
}

function isNumericWhatsAppID(value) {
  return /^\d+$/.test(String(value || ''));
}

function rememberInboundChat(chatId, chatType, jid) {
  inboundChatJIDs.set(chatKey(chatId, chatType), jid);
  if (chatType === 'private') {
    persistInboundChatJIDs();
  }
}

function loadInboundChatJIDs() {
  try {
    const raw = fs.readFileSync(INBOUND_CHAT_JIDS_PATH, 'utf8');
    const entries = JSON.parse(raw);
    if (!Array.isArray(entries)) {
      throw new Error('expected an array');
    }
    return new Map(entries.filter(([key, jid]) => typeof key === 'string' && typeof jid === 'string'));
  } catch (error) {
    if (error.code !== 'ENOENT') {
      console.warn('Could not restore persisted chat addresses:', error.message);
    }
    return new Map();
  }
}

function persistInboundChatJIDs() {
  const temporaryPath = `${INBOUND_CHAT_JIDS_PATH}.tmp`;
  try {
    fs.mkdirSync(SESSION_PATH, { recursive: true });
    fs.writeFileSync(temporaryPath, JSON.stringify([...inboundChatJIDs]), { mode: 0o600 });
    fs.renameSync(temporaryPath, INBOUND_CHAT_JIDS_PATH);
  } catch (error) {
    console.warn('Could not persist chat addresses:', error.message);
    try { fs.rmSync(temporaryPath, { force: true }); } catch (_) {}
  }
}

function requireQRAuth(req, res, next) {
  const expected = `Basic ${Buffer.from(`splitbot:${SHARED_SECRET}`).toString('base64')}`;
  const provided = req.headers.authorization || '';
  const isAuthorized = provided.length === expected.length
    && crypto.timingSafeEqual(Buffer.from(provided), Buffer.from(expected));

  if (!isAuthorized) {
    res.set('WWW-Authenticate', 'Basic realm="Divi WhatsApp QR", charset="UTF-8"');
    return res.status(401).send('Authentication required');
  }

  next();
}

function clearStaleChromiumLocks() {
  const profileDir = path.join(SESSION_PATH, 'session');
  for (const lockName of ['SingletonLock', 'SingletonCookie', 'SingletonSocket']) {
    try {
      fs.rmSync(path.join(profileDir, lockName), { force: true });
    } catch (error) {
      console.warn(`Could not clear stale Chromium ${lockName}:`, error.message);
    }
  }
}

app.listen(PORT, () => console.log(`Sidecar listening on :${PORT}`));

console.log('Initializing WhatsApp client...');
client.initialize().catch((error) => {
  console.error('WhatsApp client failed to initialize:', error);
  process.exit(1);
});

process.on('SIGTERM', async () => {
  console.log('SIGTERM received, shutting down gracefully');
  try { await client.destroy(); } catch (_) {}
  process.exit(0);
});
