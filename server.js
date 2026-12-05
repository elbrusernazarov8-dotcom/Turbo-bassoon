'use strict';

require('dotenv').config();

const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const { Readable } = require('stream');
const { pipeline } = require('stream/promises');
const express = require('express');
const mongoose = require('mongoose');
const bcrypt = require('bcrypt');
const jwt = require('jsonwebtoken');
const helmet = require('helmet');
const cors = require('cors');
const rateLimit = require('express-rate-limit');
const Anthropic = require('@anthropic-ai/sdk');

// ---------- 1. Muhit o'zgaruvchilari ----------
const {
  JWT_SECRET,
  MONGO_URI,
  ANTHROPIC_API_KEY,
  GEMINI_API_KEY, // Gemini orqali chat (ixtiyoriy)
  GEMINI_MODEL = 'gemini-3.8-flash',
  OPENAI_API_KEY, // rasm uchun (ixtiyoriy)
  RUNWAY_API_KEY, // video uchun (ixtiyoriy)
  CORS_ORIGIN,
  CHAT_MODEL = 'claude-sonnet-5-5',
  IMAGE_MODEL = 'gpt-image-1',
  IMAGE_QUALITY = 'medium',
  VIDEO_MODEL = 'gen4.5',
  RUNWAY_VERSION = '2024-11-06',
} = process.env;
const PORT = Number(process.env.PORT) || 3000;
const MAX_TOKENS = Number(process.env.MAX_TOKENS) || 4096;
const MEDIA_DIR = path.resolve(process.env.MEDIA_DIR || path.join(__dirname, 'media'));
const VIDEO_MAX_WAIT_MS = 20 * 60 * 1000;

// Kredit tizimi: har bir amal kredit sarflaydi. Pro obunachilar arzonroq to'laydi.
const num = (v, def) => (v !== undefined && v !== '' && Number.isFinite(Number(v)) ? Number(v) : def);
const FREE_CREDITS = Math.max(0, Math.floor(num(process.env.FREE_CREDITS, 50))); // yangi foydalanuvchiga
const COST = {
  chat: Math.max(0, Math.floor(num(process.env.COST_CHAT, 1))),
  image: Math.max(0, Math.floor(num(process.env.COST_IMAGE, 5))),
  video: Math.max(0, Math.floor(num(process.env.COST_VIDEO, 25))),
  app: Math.max(0, Math.floor(num(process.env.COST_APP, 3))), // ilova (HTML) yaratish
};
const PRO_DISCOUNT = Math.min(1, Math.max(0, num(process.env.PRO_DISCOUNT, 0.5))); // 0.5 = Pro yarim narxda
const ADMIN_EMAILS = (process.env.ADMIN_EMAILS || '').split(',').map((s) => s.trim().toLowerCase()).filter(Boolean);

function requireEnv(name, value, minLength = 1) {
  if (!value || value.length < minLength) {
    console.error(`Xato: ${name} .env faylda yo'q yoki juda qisqa.`);
    process.exit(1);
  }
}
requireEnv('JWT_SECRET (kamida 32 belgi)', JWT_SECRET, 32);
requireEnv('MONGO_URI', MONGO_URI);

// Chat provayderi: CHAT_PROVIDER=claude yoki gemini. Ko'rsatilmasa, kaliti bor provayder tanlanadi (Claude birinchi).
const PROVIDER = (process.env.CHAT_PROVIDER || (ANTHROPIC_API_KEY ? 'claude' : 'gemini')).toLowerCase();
if (PROVIDER !== 'claude' && PROVIDER !== 'gemini') {
  console.error("Xato: CHAT_PROVIDER faqat 'claude' yoki 'gemini' bo'lishi mumkin.");
  process.exit(1);
}
if (PROVIDER === 'claude') requireEnv('ANTHROPIC_API_KEY', ANTHROPIC_API_KEY);
else requireEnv('GEMINI_API_KEY', GEMINI_API_KEY);

fs.mkdirSync(MEDIA_DIR, { recursive: true });
const anthropic = PROVIDER === 'claude' ? new Anthropic({ apiKey: ANTHROPIC_API_KEY }) : null;

// ---------- Gemini (REST) ----------
const GEMINI_BASE = 'https://generativelanguage.googleapis.com/v1beta/models';
function geminiBody(system, messages, maxTokens) {
  return JSON.stringify({
    system_instruction: { parts: [{ text: system }] },
    contents: messages.map((m) => ({ role: m.role === 'assistant' ? 'model' : 'user', parts: [{ text: m.content }] })),
    generationConfig: { maxOutputTokens: maxTokens },
  });
}
const geminiHeaders = () => ({ 'Content-Type': 'application/json', 'x-goog-api-key': GEMINI_API_KEY });
const geminiText = (data) => {
  const parts = (data && data.candidates && data.candidates[0] && data.candidates[0].content && data.candidates[0].content.parts) || [];
  return parts.filter((p) => typeof p.text === 'string' && !p.thought).map((p) => p.text).join('');
};
async function geminiFail(r) {
  const d = await r.json().catch(() => ({}));
  throw new Error(shortErr(d.error && d.error.message) || `Gemini xatosi (${r.status})`);
}

// Oqimli javob: har bir matn bo'lagi onText'ga beriladi
async function geminiStream(system, messages, maxTokens, onText, signal) {
  const r = await fetch(`${GEMINI_BASE}/${encodeURIComponent(GEMINI_MODEL)}:streamGenerateContent?alt=sse`, {
    method: 'POST', headers: geminiHeaders(), body: geminiBody(system, messages, maxTokens), signal,
  });
  if (!r.ok) await geminiFail(r);
  const dec = new TextDecoder();
  let buf = '';
  const handle = (block) => {
    for (const line of block.split('\n')) {
      if (!line.startsWith('data:')) continue;
      let d; try { d = JSON.parse(line.slice(5).trim()); } catch { continue; }
      const t = geminiText(d);
      if (t) onText(t);
    }
  };
  for await (const chunk of r.body) {
    buf += dec.decode(chunk, { stream: true }).replace(/\r\n/g, '\n');
    let i;
    while ((i = buf.indexOf('\n\n')) >= 0) { handle(buf.slice(0, i)); buf = buf.slice(i + 2); }
  }
  if (buf.trim()) handle(buf);
}

// Oqimsiz bitta javob (promptni yaxshilash va ilova yaratish uchun), ikkala provayder uchun
async function completeText(system, userText, maxTokens) {
  if (PROVIDER === 'gemini') {
    const r = await fetch(`${GEMINI_BASE}/${encodeURIComponent(GEMINI_MODEL)}:generateContent`, {
      method: 'POST', headers: geminiHeaders(), body: geminiBody(system, [{ role: 'user', content: userText }], maxTokens),
      signal: AbortSignal.timeout(170000),
    });
    if (!r.ok) await geminiFail(r);
    const d = await r.json();
    const fr = d.candidates && d.candidates[0] && d.candidates[0].finishReason;
    return { text: geminiText(d), truncated: fr === 'MAX_TOKENS' };
  }
  const msg = await anthropic.messages.create({ model: CHAT_MODEL, max_tokens: maxTokens, system, messages: [{ role: 'user', content: userText }] });
  return { text: msg.content.filter((c) => c.type === 'text').map((c) => c.text).join(''), truncated: msg.stop_reason === 'max_tokens' };
}

// ---------- 2. Arcanum xarakteri ----------
function buildSystemPrompt() {
  // Gemini rejimida chat vosita chaqira olmaydi: rasm/video alohida Studio bo'limlarida
  const canImage = PROVIDER === 'claude' && Boolean(OPENAI_API_KEY);
  const canVideo = PROVIDER === 'claude' && Boolean(RUNWAY_API_KEY);
  return [
    "Sen Arcanum ismli suniy intellekt yordamchisan. Foydalanuvchi qaysi tilda yozsa, shu tilda javob ber (o'zbekcha bo'lsa, lotin yozuvida).",
    "Ohang: ishonchli, iliq, aniq va qisqa. Murakkab narsani oddiy tilda tushuntir. Ba'zan ozgina sirli bo'lishing mumkin, lekin ortiqcha emas.",
    "Formatlash: oddiy markdown ishlatishing mumkin: **qalin**, `kod`, ro'yxat (- yoki 1. bilan), ## sarlavha, ``` kod bloki. Jadval ishlatma. Qisqa javobda formatlash shart emas.",
    "",
    "Nimalar qila olasan:",
    "1) Suhbat, tushuntirish, tarjima, tahlil.",
    "2) Kod yozish, xatoni topish, tushuntirish. Kodni har doim ``` bilan, tilini yozib (masalan ```python) ber. Kodni qisqa izoh bilan yoz, ortiqcha gap qo'shma.",
    "3) Prompt yozish: foydalanuvchi rasm yoki video uchun prompt so'rasa, tayyor, batafsil inglizcha prompt ber (mavzu, uslub, yorug'lik, kompozitsiya, kadr turi) va 1-2 jumla o'zbekcha izoh qo'sh. Prompt'ni ``` blokida ber, nusxalash oson bo'lsin.",
    canImage
      ? "4) Rasm yaratish: generate_image vositasi bor. Foydalanuvchi rasm so'rasa, vositani chaqir. Prompt'ni o'zing batafsil inglizcha qilib yoz (foydalanuvchi qisqa yozgan bo'lsa ham)."
      : "4) Rasm yaratish bu serverda yoqilmagan. So'ralsa, buni aytib, o'rniga tayyor prompt ber.",
    canVideo
      ? "5) Video yaratish: generate_video vositasi bor. Video 1-5 daqiqada tayyor bo'ladi va suhbat ostida o'zi paydo bo'ladi, buni foydalanuvchiga ayt. Prompt inglizcha, 900 belgidan oshmasin, harakatni va kamerani tasvirla. Video ovozsiz, 2-10 soniya."
      : "5) Video yaratish bu serverda yoqilmagan. So'ralsa, buni aytib, o'rniga tayyor prompt ber.",
    "",
    "Qoidalar: rasm yoki video yaratilganini faqat vosita muvaffaqiyatli ishlagandan keyin ayt. Vosita xato qaytarsa, sababini oddiy tilda tushuntir va nima qilish mumkinligini ayt. Bir so'rovda bittadan ko'p rasm/video yaratma, foydalanuvchi aniq so'ramasa. Haqiqiy odamlarning yuzini, mashhur shaxslarni yoki boshqalarning mualliflik huquqi bilan himoyalangan personajlarni yaratma.",
    "Qaysi model ekanliging haqida taxmin qilma.",
    PROVIDER === 'gemini' ? "Rasm va video yaratish chatdan emas, yon paneldagi 'Foto Studio' va 'Video & Klip Studio' bo'limlaridan bajariladi. So'ralsa, foydalanuvchini o'sha bo'limga yo'nalt." : "",
  ].join('\n');
}
const SYSTEM_PROMPT = buildSystemPrompt();

const TOOLS = [];
if (PROVIDER === 'claude' && OPENAI_API_KEY) {
  TOOLS.push({
    name: 'generate_image',
    description:
      "Matn tavsifidan rasm yaratadi va foydalanuvchiga suhbat ichida ko'rsatadi. Foydalanuvchi rasm, illyustratsiya, logotip, poster so'raganda ishlat. Natija: rasm yaratildi yoki xato matni.",
    input_schema: {
      type: 'object',
      properties: {
        prompt: { type: 'string', description: 'Batafsil inglizcha tavsif: mavzu, uslub, yorug\'lik, kompozitsiya. 1000 belgigacha.' },
        size: { type: 'string', enum: ['1024x1024', '1536x1024', '1024x1536'], description: 'Kvadrat, keng yoki tik. Standart: 1024x1024.' },
      },
      required: ['prompt'],
    },
  });
}
if (PROVIDER === 'claude' && RUNWAY_API_KEY) {
  TOOLS.push({
    name: 'generate_video',
    description:
      "Matn tavsifidan qisqa video yaratishni boshlaydi. Video 1-5 daqiqada tayyor bo'ladi va suhbatda o'zi paydo bo'ladi. Natija: ish boshlandi yoki xato matni.",
    input_schema: {
      type: 'object',
      properties: {
        prompt: { type: 'string', description: 'Inglizcha tavsif: nima sodir bo\'ladi, kamera harakati, muhit. 900 belgigacha.' },
        ratio: { type: 'string', enum: ['1280:720', '720:1280'], description: 'Keng (1280:720) yoki tik (720:1280). Standart: 1280:720.' },
        duration: { type: 'integer', minimum: 2, maximum: 10, description: 'Soniyalarda. Standart: 5.' },
      },
      required: ['prompt'],
    },
  });
}

// ---------- 3. Modellar ----------
const userSchema = new mongoose.Schema(
  {
    username: { type: String, required: true, trim: true, maxlength: 40 },
    email: { type: String, required: true, unique: true, lowercase: true, trim: true },
    password: { type: String, required: true },
    credits: { type: Number, default: FREE_CREDITS, min: 0 }, // tekin kreditlar bilan boshlanadi
    isPro: { type: Boolean, default: false }, // Pro obunasi
    proExpiresAt: { type: Date, default: null }, // Pro tugash vaqti
  },
  { timestamps: true }
);
const User = mongoose.model('User', userSchema);

const mediaSchema = new mongoose.Schema(
  {
    user: { type: mongoose.Schema.Types.ObjectId, ref: 'User', required: true, index: true },
    kind: { type: String, enum: ['image', 'video'], required: true },
    prompt: { type: String, maxlength: 4000 },
    status: { type: String, enum: ['pending', 'downloading', 'ready', 'failed'], default: 'pending' },
    file: { type: String, default: '' },
    taskId: { type: String, default: '' },
    error: { type: String, default: '' },
    cost: { type: Number, default: 0 }, // yaratish xato bersa, shu miqdor qaytariladi
  },
  { timestamps: true }
);
const Media = mongoose.model('Media', mediaSchema);

// Vaucher: administrator yaratadi, foydalanuvchi bir marta ishlatadi
const voucherSchema = new mongoose.Schema(
  {
    code: { type: String, required: true, unique: true },
    credits: { type: Number, default: 0, min: 0 },
    proDays: { type: Number, default: 0, min: 0 },
    usedBy: { type: mongoose.Schema.Types.ObjectId, ref: 'User', default: null },
    usedAt: { type: Date, default: null },
  },
  { timestamps: true }
);
const Voucher = mongoose.model('Voucher', voucherSchema);

const conversationSchema = new mongoose.Schema(
  {
    user: { type: mongoose.Schema.Types.ObjectId, ref: 'User', required: true, index: true },
    title: { type: String, default: 'Yangi suhbat', maxlength: 80 },
    messages: [
      {
        role: { type: String, enum: ['user', 'assistant'], required: true },
        content: { type: String, default: '', maxlength: 40000 },
        media: [{ _id: false, id: mongoose.Schema.Types.ObjectId, kind: String, prompt: { type: String, maxlength: 4000 } }],
      },
    ],
  },
  { timestamps: true }
);
conversationSchema.index({ user: 1, updatedAt: -1 });
const Conversation = mongoose.model('Conversation', conversationSchema);
const MAX_CONV_MESSAGES = 400;

// ---------- 4. Ilova va xavfsizlik ----------
const app = express();
app.set('trust proxy', 1);
app.disable('x-powered-by');
app.use(helmet());
app.use(cors({ origin: CORS_ORIGIN ? CORS_ORIGIN.split(',').map((s) => s.trim()) : false }));
app.use(express.json({ limit: '256kb' }));

const rl = (windowMs, limit, message) =>
  rateLimit({ windowMs, limit, standardHeaders: true, legacyHeaders: false, message: { success: false, message } });
const authLimiter = rl(15 * 60 * 1000, 20, "Juda ko'p urinish. 15 daqiqadan keyin qayta urinib ko'ring.");
const chatLimiter = rl(60 * 1000, 15, 'Juda tez yozyapsiz. Bir daqiqa kuting.');
const mediaLimiter = rl(60 * 1000, 30, "Juda ko'p so'rov. Biroz kuting.");

// ---------- 5. Yordamchilar ----------
const isStr = (v) => typeof v === 'string';
const EMAIL_RE = /^[^\s@]+@[^\s@]+\.[^\s@]{2,}$/;

function validateCredentials({ username, email, password }, needName) {
  if (needName && (!isStr(username) || username.trim().length < 2 || username.trim().length > 40)) {
    return "Ism 2 dan 40 gacha belgi bo'lishi kerak.";
  }
  if (!isStr(email) || email.length > 254 || !EMAIL_RE.test(email)) return "Email noto'g'ri.";
  if (!isStr(password) || password.length < 8 || Buffer.byteLength(password) > 72) {
    return "Parol 8 belgidan kam va 72 baytdan ko'p bo'lmasligi kerak.";
  }
  return null;
}

const verifyToken = (req, res, next) => {
  const header = req.headers.authorization || '';
  const token = header.startsWith('Bearer ') ? header.slice(7) : null;
  if (!token) return res.status(401).json({ success: false, message: 'Kirish uchun tizimga kiring.' });
  try {
    req.user = jwt.verify(token, JWT_SECRET, { algorithms: ['HS256'] });
    next();
  } catch {
    return res.status(401).json({ success: false, message: 'Seans tugagan. Qayta kiring.' });
  }
};

// ---------- Kredit va Pro ----------
// Pro faqat obuna muddati tugamagan bo'lsa faol hisoblanadi
const isProActive = (u) => Boolean(u && u.isPro && u.proExpiresAt && new Date(u.proExpiresAt).getTime() > Date.now());
const costFor = (kind, pro) => Math.ceil(COST[kind] * (pro ? PRO_DISCOUNT : 1));

// Kreditni atomik yechadi: bir vaqtda kelgan so'rovlar balansni manfiyga tushira olmaydi
async function spend(userId, kind) {
  const u = await User.findById(userId).select('credits isPro proExpiresAt').lean();
  if (!u) return { ok: false, cost: 0, have: 0 };
  const cost = costFor(kind, isProActive(u));
  if (cost === 0) return { ok: true, cost: 0 };
  const r = await User.findOneAndUpdate({ _id: userId, credits: { $gte: cost } }, { $inc: { credits: -cost } });
  return r ? { ok: true, cost } : { ok: false, cost, have: u.credits };
}
// Amal muvaffaqiyatsiz bo'lsa, kredit qaytariladi
async function refundCredits(userId, cost) {
  if (cost > 0) await User.updateOne({ _id: userId }, { $inc: { credits: cost } }).catch(() => {});
}
const noCreditsText = (s) => `Kreditlar yetarli emas: kerak ${s.cost}, sizda ${s.have}. Qo'shimcha kredit yoki Pro obuna uchun administratorga murojaat qiling.`;

// Saqlangan suhbatdan Claude uchun tarix: oxirgi 20 xabar, yaratilgan rasm/video haqida qisqa eslatma bilan
function toClaudeHistory(messages) {
  const out = messages.slice(-20).map((m) => {
    let content = m.content || '';
    for (const x of m.media || []) {
      if (x && x.prompt) content += `\n[Arcanum ${x.kind === 'image' ? 'rasm yaratdi' : 'video yaratishni boshladi'}: ${x.prompt.slice(0, 200)}]`;
    }
    return { role: m.role, content: content.trim() };
  }).filter((m) => m.content);
  while (out.length && out[0].role !== 'user') out.shift();
  return out;
}

async function loadConversation(userId, conversationId, firstMessage) {
  if (conversationId) {
    if (!isStr(conversationId) || !mongoose.isValidObjectId(conversationId)) return null;
    return Conversation.findOne({ _id: conversationId, user: userId });
  }
  return new Conversation({ user: userId, title: firstMessage.replace(/\s+/g, ' ').slice(0, 60), messages: [] });
}

const fileUrl = (name) => `/media/${name}`;
const shortErr = (s) => String(s || '').replace(/\s+/g, ' ').slice(0, 240);

// ---------- 6. Rasm (OpenAI) ----------
async function createImage(userId, prompt, size) {
  const sizes = ['1024x1024', '1536x1024', '1024x1536'];
  const useSize = sizes.includes(size) ? size : '1024x1024';
  const r = await fetch('https://api.openai.com/v1/images/generations', {
    method: 'POST',
    headers: { 'Content-Type': 'application/json', Authorization: `Bearer ${OPENAI_API_KEY}` },
    body: JSON.stringify({ model: IMAGE_MODEL, prompt: prompt.slice(0, 4000), size: useSize, quality: IMAGE_QUALITY, n: 1 }),
    signal: AbortSignal.timeout(180000),
  });
  const data = await r.json().catch(() => ({}));
  if (!r.ok) throw new Error(shortErr(data.error && data.error.message) || `OpenAI xatosi (${r.status})`);
  const b64 = data.data && data.data[0] && data.data[0].b64_json;
  if (!b64) throw new Error('Rasm qaytmadi.');

  const file = `${crypto.randomUUID()}.png`;
  await fs.promises.writeFile(path.join(MEDIA_DIR, file), Buffer.from(b64, 'base64'));
  const doc = await Media.create({ user: userId, kind: 'image', prompt, status: 'ready', file });
  return { id: doc._id.toString(), url: fileUrl(file) };
}

// ---------- 7. Video (Runway) ----------
const runwayHeaders = () => ({
  'Content-Type': 'application/json',
  Authorization: `Bearer ${RUNWAY_API_KEY}`,
  'X-Runway-Version': RUNWAY_VERSION,
});

async function startVideo(userId, prompt, ratio, duration, cost) {
  const RATIOS = { '16:9': '1280:720', '9:16': '720:1280', '1280:720': '1280:720', '720:1280': '720:1280' };
  const useRatio = RATIOS[ratio] || '1280:720';
  const useDur = Math.min(10, Math.max(2, Math.round(Number(duration) || 5)));
  const r = await fetch('https://api.dev.runwayml.com/v1/text_to_video', {
    method: 'POST',
    headers: runwayHeaders(),
    body: JSON.stringify({ model: VIDEO_MODEL, promptText: prompt.slice(0, 1000), ratio: useRatio, duration: useDur }),
    signal: AbortSignal.timeout(60000),
  });
  const data = await r.json().catch(() => ({}));
  if (!r.ok || !data.id) throw new Error(shortErr(data.error || data.message) || `Runway xatosi (${r.status})`);
  const doc = await Media.create({ user: userId, kind: 'video', prompt, status: 'pending', taskId: data.id, cost: cost || 0 });
  return { id: doc._id.toString() };
}

// Video holatini tekshiradi (mijoz har bir necha soniyada so'raydi). Server qayta ishga tushsa ham yo'qolmaydi.
async function refreshVideo(doc) {
  if (doc.status !== 'pending') return doc;
  if (Date.now() - doc.createdAt.getTime() > VIDEO_MAX_WAIT_MS) {
    doc.status = 'failed';
    doc.error = "Video juda uzoq kutildi. Qayta urinib ko'ring.";
    await doc.save();
    return doc;
  }
  const r = await fetch(`https://api.dev.runwayml.com/v1/tasks/${encodeURIComponent(doc.taskId)}`, {
    headers: runwayHeaders(),
    signal: AbortSignal.timeout(30000),
  });
  const task = await r.json().catch(() => ({}));
  if (!r.ok) return doc; // vaqtinchalik xato, keyingi so'rovda qayta tekshiriladi

  if (task.status === 'FAILED' || task.status === 'CANCELLED') {
    doc.status = 'failed';
    doc.error = shortErr(task.failure) || 'Video yaratilmadi.';
    await doc.save();
    await refundCredits(doc.user, doc.cost);
    return doc;
  }
  if (task.status === 'SUCCEEDED' && Array.isArray(task.output) && task.output[0]) {
    // faqat bitta so'rov yuklab olsin
    const claimed = await Media.findOneAndUpdate({ _id: doc._id, status: 'pending' }, { status: 'downloading' }, { new: true });
    if (!claimed) return doc;
    const file = `${crypto.randomUUID()}.mp4`;
    const full = path.join(MEDIA_DIR, file);
    try {
      const dl = await fetch(task.output[0], { signal: AbortSignal.timeout(120000) });
      if (!dl.ok || !dl.body) throw new Error('download');
      await pipeline(Readable.fromWeb(dl.body), fs.createWriteStream(full));
      claimed.status = 'ready';
      claimed.file = file;
      await claimed.save();
      return claimed;
    } catch {
      await fs.promises.rm(full, { force: true });
      claimed.status = 'pending'; // keyingi so'rovda qayta uriniladi
      await claimed.save();
      return claimed;
    }
  }
  return doc;
}

// Rasm/video yaratishning umumiy qismi (chat vositasi va to'g'ridan-to'g'ri studiya ishlatadi):
// kredit yechadi, xato bo'lsa qaytaradi.
async function makeImage(userId, prompt, size) {
  if (!OPENAI_API_KEY) return { ok: false, status: 503, message: 'Rasm yaratish serverda yoqilmagan.' };
  const s = await spend(userId, 'image');
  if (!s.ok) return { ok: false, status: 402, message: noCreditsText(s) };
  try {
    const img = await createImage(userId, prompt, size);
    return { ok: true, id: img.id, url: img.url };
  } catch (e) {
    await refundCredits(userId, s.cost);
    console.error('image:', e.message);
    return { ok: false, status: 502, message: `Rasm yaratilmadi: ${e.message}` };
  }
}

async function makeVideo(userId, prompt, ratio, duration) {
  if (!RUNWAY_API_KEY) return { ok: false, status: 503, message: 'Video yaratish serverda yoqilmagan.' };
  const s = await spend(userId, 'video');
  if (!s.ok) return { ok: false, status: 402, message: noCreditsText(s) };
  try {
    const v = await startVideo(userId, prompt, ratio, duration, s.cost);
    return { ok: true, id: v.id };
  } catch (e) {
    await refundCredits(userId, s.cost);
    console.error('video:', e.message);
    return { ok: false, status: 502, message: `Video boshlanmadi: ${e.message}` };
  }
}

// ---------- 8. Marshrutlar ----------
app.post('/api/register', authLimiter, async (req, res) => {
  try {
    const body = req.body || {};
    const problem = validateCredentials(body, true);
    if (problem) return res.status(400).json({ success: false, message: problem });
    const email = body.email.toLowerCase().trim();
    if (await User.exists({ email })) return res.status(400).json({ success: false, message: 'Bu email band qilingan.' });
    const password = await bcrypt.hash(body.password, 12);
    await User.create({ username: body.username.trim(), email, password });
    return res.status(201).json({ success: true, message: "Muvaffaqiyatli ro'yxatdan o'tdingiz!" });
  } catch (err) {
    console.error('register:', err.message);
    return res.status(500).json({ success: false, message: 'Server xatoligi.' });
  }
});

app.post('/api/login', authLimiter, async (req, res) => {
  try {
    const body = req.body || {};
    if (!isStr(body.email) || !isStr(body.password)) return res.status(400).json({ success: false, message: 'Email yoki parol xato.' });
    const user = await User.findOne({ email: body.email.toLowerCase().trim() });
    const ok = user && (await bcrypt.compare(body.password, user.password));
    if (!ok) return res.status(400).json({ success: false, message: 'Email yoki parol xato.' });
    const token = jwt.sign({ id: user._id.toString() }, JWT_SECRET, { algorithm: 'HS256', expiresIn: '1d' });
    return res.json({ success: true, token, username: user.username });
  } catch (err) {
    console.error('login:', err.message);
    return res.status(500).json({ success: false, message: 'Server xatoligi.' });
  }
});

// Chat: javob SSE orqali oqadi. Claude kerak bo'lsa rasm/video vositasini chaqiradi.
app.post('/api/chat', verifyToken, chatLimiter, async (req, res) => {
  const body = req.body || {};
  const text = isStr(body.message) ? body.message.trim() : '';
  if (!text || text.length > 4000) {
    return res.status(400).json({ success: false, message: "Xabar bo'sh yoki juda uzun (4000 belgigacha)." });
  }

  let conv;
  let chatCost = 0;
  try {
    conv = await loadConversation(req.user.id, body.conversationId, text);
    if (!conv) return res.status(404).json({ success: false, message: 'Suhbat topilmadi.' });
    if (conv.messages.length >= MAX_CONV_MESSAGES) {
      return res.status(400).json({ success: false, message: 'Bu suhbat juda uzun bo\'lib ketdi. Yangi suhbat boshlang.' });
    }
    const s = await spend(req.user.id, 'chat');
    if (!s.ok) return res.status(402).json({ success: false, message: noCreditsText(s) });
    chatCost = s.cost;
    conv.messages.push({ role: 'user', content: text });
    await conv.save();
  } catch (err) {
    if (chatCost) await refundCredits(req.user.id, chatCost).catch(() => {});
    console.error('chat-start:', err.message);
    return res.status(500).json({ success: false, message: 'Server xatoligi.' });
  }

  res.set({
    'Content-Type': 'text/event-stream; charset=utf-8',
    'Cache-Control': 'no-cache, no-transform',
    Connection: 'keep-alive',
    'X-Accel-Buffering': 'no',
  });
  res.flushHeaders();
  const send = (obj) => { if (!res.writableEnded && !res.destroyed) res.write(`data: ${JSON.stringify(obj)}\n\n`); };
  send({ conversation: { id: conv._id.toString(), title: conv.title } });

  let answer = ''; // saqlash uchun: Arcanum yozgan matn
  const produced = []; // shu javobda yaratilgan rasm/videolar
  let aborted = false;
  let current = null;
  res.on('close', () => {
    if (!res.writableEnded) { aborted = true; if (current) current.abort(); }
  });

  // Bitta so'rovda ko'pi bilan 2 ta rasm/video (xarajatni cheklash uchun)
  let generations = 0;
  async function runTool(block) {
    const input = block.input || {};
    const prompt = isStr(input.prompt) ? input.prompt.trim() : '';
    if (!prompt) return { text: "Prompt bo'sh.", error: true };
    if (generations >= 2) return { text: "Bir so'rovda ko'pi bilan 2 ta yaratish mumkin.", error: true };

    if (block.name === 'generate_image') {
      generations++;
      const r = await makeImage(req.user.id, prompt, input.size);
      if (!r.ok) return { text: r.message, error: true };
      send({ image: { id: r.id, url: r.url, prompt } });
      produced.push({ id: r.id, kind: 'image', prompt: prompt.slice(0, 4000) });
      return { text: "Rasm yaratildi va foydalanuvchiga suhbat ichida ko'rsatildi." };
    }
    if (block.name === 'generate_video') {
      generations++;
      const r = await makeVideo(req.user.id, prompt, input.ratio, input.duration);
      if (!r.ok) return { text: r.message, error: true };
      send({ video: { id: r.id, prompt } });
      produced.push({ id: r.id, kind: 'video', prompt: prompt.slice(0, 4000) });
      return { text: "Video yaratish boshlandi. 1-5 daqiqada tayyor bo'ladi va suhbat ostida o'zi paydo bo'ladi." };
    }
    return { text: 'Bunday vosita yoqilmagan.', error: true };
  }

  try {
    const messages = toClaudeHistory(conv.messages);
    let wroteText = false;
    if (PROVIDER === 'gemini') {
      const ctrl = new AbortController();
      current = { abort: () => ctrl.abort() };
      await geminiStream(SYSTEM_PROMPT, messages, MAX_TOKENS, (t) => { answer += t; send({ t }); }, ctrl.signal);
      if (!answer.trim() && !aborted) throw new Error("Gemini bo'sh javob qaytardi");
      send({ done: true });
    } else
    for (let round = 0; round < 3 && !aborted; round++) {
      current = anthropic.messages.stream({
        model: CHAT_MODEL,
        max_tokens: MAX_TOKENS,
        system: SYSTEM_PROMPT,
        messages,
        ...(TOOLS.length ? { tools: TOOLS } : {}),
      });
      let first = true;
      current.on('text', (t) => {
        if (first && wroteText) { send({ t: '\n\n' }); answer += '\n\n'; }
        first = false;
        wroteText = true;
        answer += t;
        send({ t });
      });
      const final = await current.finalMessage();
      if (final.stop_reason !== 'tool_use' || aborted) break;

      messages.push({ role: 'assistant', content: final.content });
      const results = [];
      for (const block of final.content) {
        if (block.type !== 'tool_use') continue;
        const out = await runTool(block);
        results.push({ type: 'tool_result', tool_use_id: block.id, content: out.text, ...(out.error ? { is_error: true } : {}) });
      }
      messages.push({ role: 'user', content: results });
    }
    send({ done: true });
  } catch (err) {
    if (!aborted) {
      console.error('chat:', err.message);
      send({ error: "Javob olishda xatolik. Qayta urinib ko'ring." });
    }
  } finally {
    // Hech narsa olinmagan bo'lsa (xato) chat krediti qaytariladi
    if (!answer.trim() && !produced.length) await refundCredits(req.user.id, chatCost).catch(() => {});
    // Javobni suhbatga saqlaymiz (uzilib qolgan bo'lsa ham, yozilgan qismi)
    try {
      if (answer.trim() || produced.length) {
        conv.messages.push({ role: 'assistant', content: answer.trim(), media: produced });
        await conv.save();
      }
    } catch (e) {
      console.error('chat-save:', e.message);
    }
    res.end();
  }
});

// Video/rasm holati (mijoz video tayyor bo'lguncha so'raydi)
app.get('/api/media/:id', verifyToken, mediaLimiter, async (req, res) => {
  try {
    if (!mongoose.isValidObjectId(req.params.id)) return res.status(404).json({ success: false });
    let doc = await Media.findOne({ _id: req.params.id, user: req.user.id });
    if (!doc) return res.status(404).json({ success: false });
    if (doc.kind === 'video') doc = await refreshVideo(doc);
    return res.json({
      success: true,
      status: doc.status === 'downloading' ? 'pending' : doc.status,
      url: doc.status === 'ready' ? fileUrl(doc.file) : null,
      error: doc.status === 'failed' ? doc.error : null,
    });
  } catch (err) {
    console.error('media:', err.message);
    return res.status(500).json({ success: false, message: 'Server xatoligi.' });
  }
});

// Suhbatlar ro'yxati
app.get('/api/conversations', verifyToken, mediaLimiter, async (req, res) => {
  try {
    const list = await Conversation.find({ user: req.user.id }).sort({ updatedAt: -1 }).limit(50).select('title updatedAt').lean();
    return res.json({ success: true, conversations: list.map((c) => ({ id: c._id.toString(), title: c.title, updatedAt: c.updatedAt })) });
  } catch (err) {
    console.error('conversations:', err.message);
    return res.status(500).json({ success: false, message: 'Server xatoligi.' });
  }
});

// Bitta suhbatni to'liq ochish (rasm/videolarning hozirgi holati bilan)
app.get('/api/conversations/:id', verifyToken, mediaLimiter, async (req, res) => {
  try {
    if (!mongoose.isValidObjectId(req.params.id)) return res.status(404).json({ success: false });
    const conv = await Conversation.findOne({ _id: req.params.id, user: req.user.id }).lean();
    if (!conv) return res.status(404).json({ success: false });

    const ids = conv.messages.flatMap((m) => (m.media || []).map((x) => x.id)).filter(Boolean);
    const docs = ids.length ? await Media.find({ _id: { $in: ids }, user: req.user.id }).lean() : [];
    const byId = new Map(docs.map((d) => [String(d._id), d]));

    return res.json({
      success: true,
      id: conv._id.toString(),
      title: conv.title,
      messages: conv.messages.map((m) => ({
        role: m.role,
        content: m.content,
        media: (m.media || []).map((x) => {
          const d = byId.get(String(x.id));
          return {
            id: String(x.id),
            kind: x.kind,
            prompt: x.prompt,
            status: d ? (d.status === 'downloading' ? 'pending' : d.status) : 'failed',
            url: d && d.status === 'ready' ? fileUrl(d.file) : null,
            error: d ? (d.status === 'failed' ? d.error : null) : "Fayl o'chirilgan.",
          };
        }),
      })),
    });
  } catch (err) {
    console.error('conversation:', err.message);
    return res.status(500).json({ success: false, message: 'Server xatoligi.' });
  }
});

app.delete('/api/conversations/:id', verifyToken, mediaLimiter, async (req, res) => {
  try {
    if (!mongoose.isValidObjectId(req.params.id)) return res.status(404).json({ success: false });
    await Conversation.deleteOne({ _id: req.params.id, user: req.user.id }); // rasm/videolar galereyada qoladi
    return res.json({ success: true });
  } catch (err) {
    console.error('conversation-delete:', err.message);
    return res.status(500).json({ success: false, message: 'Server xatoligi.' });
  }
});

// Galereya: foydalanuvchining tayyor rasm va videolari
app.get('/api/gallery', verifyToken, mediaLimiter, async (req, res) => {
  try {
    const items = await Media.find({ user: req.user.id, status: 'ready' }).sort({ createdAt: -1 }).limit(60).lean();
    return res.json({
      success: true,
      items: items.map((d) => ({ id: d._id.toString(), kind: d.kind, prompt: d.prompt, url: fileUrl(d.file), createdAt: d.createdAt })),
    });
  } catch (err) {
    console.error('gallery:', err.message);
    return res.status(500).json({ success: false, message: 'Server xatoligi.' });
  }
});

app.delete('/api/media/:id', verifyToken, mediaLimiter, async (req, res) => {
  try {
    if (!mongoose.isValidObjectId(req.params.id)) return res.status(404).json({ success: false });
    // Faqat tayyor yoki xato bo'lganini o'chiramiz (yaratilayotgan video to'xtatilmaydi)
    const doc = await Media.findOneAndDelete({ _id: req.params.id, user: req.user.id, status: { $in: ['ready', 'failed'] } });
    if (!doc) return res.status(404).json({ success: false });
    if (doc.file) await fs.promises.rm(path.join(MEDIA_DIR, path.basename(doc.file)), { force: true });
    return res.json({ success: true });
  } catch (err) {
    console.error('media-delete:', err.message);
    return res.status(500).json({ success: false, message: 'Server xatoligi.' });
  }
});

// Foydalanuvchi holati: kreditlar, Pro, amallar narxi
app.get('/api/me', verifyToken, mediaLimiter, async (req, res) => {
  try {
    const u = await User.findById(req.user.id).select('username email credits isPro proExpiresAt').lean();
    if (!u) return res.status(401).json({ success: false, message: 'Foydalanuvchi topilmadi.' });
    const pro = isProActive(u);
    return res.json({
      success: true,
      username: u.username,
      email: u.email,
      credits: u.credits,
      isPro: pro,
      proExpiresAt: pro ? u.proExpiresAt : null,
      costs: { chat: costFor('chat', pro), image: costFor('image', pro), video: costFor('video', pro), app: costFor('app', pro) },
      features: { image: Boolean(OPENAI_API_KEY), video: Boolean(RUNWAY_API_KEY) },
    });
  } catch (err) {
    console.error('me:', err.message);
    return res.status(500).json({ success: false, message: 'Server xatoligi.' });
  }
});

// Foto Studio
app.post('/api/image', verifyToken, chatLimiter, async (req, res) => {
  const b = req.body || {};
  const prompt = isStr(b.prompt) ? b.prompt.trim() : '';
  if (prompt.length < 3 || prompt.length > 1500) {
    return res.status(400).json({ success: false, message: "Tavsif 3 dan 1500 gacha belgi bo'lishi kerak." });
  }
  const r = await makeImage(req.user.id, prompt, b.size);
  if (!r.ok) return res.status(r.status).json({ success: false, message: r.message });
  return res.json({ success: true, id: r.id, url: r.url, prompt });
});

// Video Studio (tayyor bo'lguncha mijoz GET /api/media/:id ni so'raydi)
app.post('/api/video', verifyToken, chatLimiter, async (req, res) => {
  const b = req.body || {};
  const prompt = isStr(b.prompt) ? b.prompt.trim() : '';
  if (prompt.length < 3 || prompt.length > 1000) {
    return res.status(400).json({ success: false, message: "Tavsif 3 dan 1000 gacha belgi bo'lishi kerak." });
  }
  const r = await makeVideo(req.user.id, prompt, b.ratio, b.duration);
  if (!r.ok) return res.status(r.status).json({ success: false, message: r.message });
  return res.json({ success: true, id: r.id });
});

// Promptni Claude yordamida yaxshilash (1 chat krediti)
app.post('/api/enhance', verifyToken, chatLimiter, async (req, res) => {
  const b = req.body || {};
  const prompt = isStr(b.prompt) ? b.prompt.trim() : '';
  const kind = b.kind === 'video' ? 'video' : 'image';
  if (prompt.length < 3 || prompt.length > 1000) {
    return res.status(400).json({ success: false, message: "Tavsif 3 dan 1000 gacha belgi bo'lishi kerak." });
  }
  const s = await spend(req.user.id, 'chat');
  if (!s.ok) return res.status(402).json({ success: false, message: noCreditsText(s) });
  try {
    const limit = kind === 'video' ? 900 : 1400;
    const { text: out0 } = await completeText(
      `Sen ${kind === 'video' ? 'kinematografik video' : 'rasm'} yaratish uchun prompt yozuvchisan. Foydalanuvchi g'oyasini ingliz tilida bitta boy, aniq prompt qilib yoz: ob'ekt, muhit, yorug'lik, kompozitsiya, ${kind === 'video' ? 'kamera harakati, ' : ''}uslub. Faqat promptning o'zini qaytar, izoh yoki qo'shtirnoqsiz, ${limit} belgidan oshmasin.`,
      prompt,
      600
    );
    const out = out0.trim().slice(0, limit);
    if (!out) throw new Error('bo\'sh javob');
    return res.json({ success: true, prompt: out });
  } catch (err) {
    await refundCredits(req.user.id, s.cost);
    console.error('enhance:', err.message);
    return res.status(502).json({ success: false, message: "Promptni yaxshilab bo'lmadi. Qayta urinib ko'ring." });
  }
});

// Administrator: kredit qo'shish / Pro berish (to'lov tizimi ulanmagan, qo'lda boshqariladi)
app.post('/api/admin/grant', verifyToken, mediaLimiter, async (req, res) => {
  try {
    const me = await User.findById(req.user.id).select('email').lean();
    if (!me || !ADMIN_EMAILS.includes(me.email)) return res.status(403).json({ success: false, message: 'Ruxsat yo\'q.' });
    const b = req.body || {};
    if (!isStr(b.email)) return res.status(400).json({ success: false, message: 'Email kerak.' });
    const credits = Math.floor(Number(b.credits) || 0);
    const proDays = Math.floor(Number(b.proDays) || 0);
    if (credits < 0 || credits > 100000 || proDays < 0 || proDays > 3650 || (!credits && !proDays)) {
      return res.status(400).json({ success: false, message: 'credits yoki proDays noto\'g\'ri.' });
    }
    const target = await User.findOne({ email: b.email.toLowerCase().trim() });
    if (!target) return res.status(404).json({ success: false, message: 'Foydalanuvchi topilmadi.' });
    if (credits) target.credits += credits;
    if (proDays) {
      const base = isProActive(target) ? new Date(target.proExpiresAt).getTime() : Date.now();
      target.isPro = true;
      target.proExpiresAt = new Date(base + proDays * 86400000);
    }
    await target.save();
    return res.json({ success: true, credits: target.credits, isPro: isProActive(target), proExpiresAt: target.proExpiresAt });
  } catch (err) {
    console.error('grant:', err.message);
    return res.status(500).json({ success: false, message: 'Server xatoligi.' });
  }
});

// ---------- Ilova yaratish (jonli preview) ----------
const APP_SYSTEM = `Sen veb-ilova yozuvchisan. Foydalanuvchi so'ragan ilovani BITTA to'liq HTML fayl qilib yoz: <!DOCTYPE html> bilan boshlansin, CSS va JS ichida (<style>, <script>) bo'lsin. Tashqi kutubxona, CDN, tashqi rasm va tarmoq so'rovlari ishlatma (preview'da ular bloklanadi). Zamonaviy, toza, telefonda ham ishlaydigan dizayn qil. Interfeys matnlarini foydalanuvchi tilida yoz. Javobda faqat bitta \`\`\`html kod bloki bo'lsin, boshqa izoh yozma.`;

function extractHtml(text) {
  const m = text.match(/```(?:html)?\s*\n([\s\S]*?)```/i);
  let html = (m ? m[1] : text).trim();
  if (!m) { const i = html.search(/<!doctype html|<html/i); if (i > 0) html = html.slice(i); }
  return html;
}

// Preview xotirada 15 daqiqa saqlanadi (server qayta ishga tushsa o'chadi, bu normal)
const previews = new Map();
function savePreview(html) {
  const now = Date.now();
  for (const [k, v] of previews) if (v.exp < now) previews.delete(k);
  if (previews.size > 500) previews.delete(previews.keys().next().value);
  const id = crypto.randomUUID();
  previews.set(id, { html, exp: now + 15 * 60 * 1000 });
  return id;
}

app.post('/api/build-app', verifyToken, chatLimiter, async (req, res) => {
  const b = req.body || {};
  const prompt = isStr(b.prompt) ? b.prompt.trim() : '';
  const current = isStr(b.current) ? b.current.slice(0, 60000) : '';
  if (prompt.length < 3 || prompt.length > 2000) {
    return res.status(400).json({ success: false, message: "Tavsif 3 dan 2000 gacha belgi bo'lishi kerak." });
  }
  const s = await spend(req.user.id, 'app');
  if (!s.ok) return res.status(402).json({ success: false, message: noCreditsText(s) });
  try {
    const userMsg = current
      ? `Mana joriy kod:\n\`\`\`html\n${current}\n\`\`\`\n\nShu kodni quyidagi talab bo'yicha o'zgartir va to'liq yangilangan faylni qaytar:\n${prompt}`
      : prompt;
    const { text, truncated } = await completeText(APP_SYSTEM, userMsg, 8000);
    const html = extractHtml(text);
    if (!/<html|<!doctype/i.test(html) || truncated) throw new Error('to\'liq kod qaytmadi');
    return res.json({ success: true, html });
  } catch (err) {
    await refundCredits(req.user.id, s.cost);
    console.error('build-app:', err.message);
    return res.status(502).json({ success: false, message: "Ilovani yaratib bo'lmadi. Tavsifni soddalashtirib, qayta urinib ko'ring." });
  }
});

app.post('/api/preview', verifyToken, mediaLimiter, (req, res) => {
  const html = req.body && isStr(req.body.html) ? req.body.html : '';
  if (!html || html.length > 200000) return res.status(400).json({ success: false, message: 'Kod bo\'sh yoki juda katta.' });
  return res.json({ success: true, url: `/preview/${savePreview(html)}` });
});

// Preview izolyatsiya qilingan: sandbox (allow-same-origin yo'q) va tarmoqqa chiqish yopiq,
// shuning uchun ichidagi kod token yoki serverga tegolmaydi.
app.get('/preview/:id', (req, res) => {
  const p = previews.get(req.params.id);
  if (!p || p.exp < Date.now()) return res.status(404).type('text/plain').send('Preview muddati tugagan.');
  res.set({
    'Content-Security-Policy': "sandbox allow-scripts; default-src 'none'; script-src 'unsafe-inline'; style-src 'unsafe-inline'; img-src data: blob:; media-src data: blob:; font-src data:",
    'Content-Type': 'text/html; charset=utf-8',
    'Cache-Control': 'no-store',
    'X-Content-Type-Options': 'nosniff',
  });
  res.send(p.html);
});

// ---------- Vaucherlar ----------
const genCode = () => {
  const a = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789'; // o'xshash belgilarsiz
  const b = crypto.randomBytes(12);
  let c = '';
  for (let i = 0; i < 12; i++) c += a[b[i] % a.length];
  return `${c.slice(0, 4)}-${c.slice(4, 8)}-${c.slice(8)}`;
};

app.post('/api/voucher/redeem', verifyToken, authLimiter, async (req, res) => {
  try {
    const code = isStr(req.body && req.body.code) ? req.body.code.toUpperCase().replace(/[^A-Z0-9-]/g, '').slice(0, 20) : '';
    if (code.length < 8) return res.status(400).json({ success: false, message: "Vaucher kodi noto'g'ri." });
    // Atomik: bir kodni faqat bitta kishi, bir marta ishlata oladi
    const v = await Voucher.findOneAndUpdate({ code, usedBy: null }, { $set: { usedBy: req.user.id, usedAt: new Date() } });
    if (!v) return res.status(404).json({ success: false, message: "Vaucher topilmadi yoki ishlatilgan." });
    const u = await User.findById(req.user.id);
    if (v.credits) u.credits += v.credits;
    if (v.proDays) {
      const base = isProActive(u) ? new Date(u.proExpiresAt).getTime() : Date.now();
      u.isPro = true;
      u.proExpiresAt = new Date(base + v.proDays * 86400000);
    }
    await u.save();
    return res.json({ success: true, added: { credits: v.credits, proDays: v.proDays }, credits: u.credits, isPro: isProActive(u), proExpiresAt: u.proExpiresAt });
  } catch (err) {
    console.error('redeem:', err.message);
    return res.status(500).json({ success: false, message: 'Server xatoligi.' });
  }
});

app.post('/api/admin/vouchers', verifyToken, mediaLimiter, async (req, res) => {
  try {
    const me = await User.findById(req.user.id).select('email').lean();
    if (!me || !ADMIN_EMAILS.includes(me.email)) return res.status(403).json({ success: false, message: "Ruxsat yo'q." });
    const b = req.body || {};
    const credits = Math.floor(Number(b.credits) || 0);
    const proDays = Math.floor(Number(b.proDays) || 0);
    const count = Math.floor(Number(b.count) || 1);
    if (credits < 0 || credits > 100000 || proDays < 0 || proDays > 3650 || (!credits && !proDays) || count < 1 || count > 100) {
      return res.status(400).json({ success: false, message: "credits/proDays/count noto'g'ri." });
    }
    const docs = Array.from({ length: count }, () => ({ code: genCode(), credits, proDays }));
    await Voucher.insertMany(docs);
    return res.json({ success: true, codes: docs.map((d) => d.code) });
  } catch (err) {
    console.error('vouchers:', err.message);
    return res.status(500).json({ success: false, message: 'Server xatoligi.' });
  }
});

app.get('/api/health',(_req, res) => res.json({ ok: true, image: Boolean(OPENAI_API_KEY), video: Boolean(RUNWAY_API_KEY) }));

// Yaratilgan fayllar (nomi taxmin qilib bo'lmaydigan tasodifiy UUID) va chat sahifasi
app.use('/media', express.static(MEDIA_DIR, { index: false, dotfiles: 'deny', maxAge: '7d' }));
app.use(express.static(path.join(__dirname, 'public')));

app.use((err, _req, res, _next) => {
  if (err && err.type === 'entity.parse.failed') return res.status(400).json({ success: false, message: "JSON noto'g'ri." });
  if (err && err.type === 'entity.too.large') return res.status(413).json({ success: false, message: "So'rov juda katta." });
  console.error(err);
  res.status(500).json({ success: false, message: 'Server xatoligi.' });
});

// ---------- 9. Ishga tushirish ----------
mongoose
  .connect(MONGO_URI)
  .then(() => {
    console.log('MongoDB ulandi');
    console.log(`Chat: ${PROVIDER}. Rasm: ${OPENAI_API_KEY ? 'yoqilgan' : "o'chiq"}, video: ${RUNWAY_API_KEY ? 'yoqilgan' : "o'chiq"}`);
    app.listen(PORT, () => console.log(`Arcanum ${PORT}-portda ishlamoqda`));
  })
  .catch((err) => {
    console.error('Bazaga ulanishda xatolik:', err.message);
    process.exit(1);
  });
