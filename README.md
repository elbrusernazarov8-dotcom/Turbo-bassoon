# Pro AI Studio

Bitta sahifada to'rt bo'lim: **AI Chat & Kod**, **Foto Studio**, **Video & Klip Studio**, **Mening loyihalarim**.
Dizayn: to'q rang, neon aksent, shaffof (glassmorphism) kartalar, telefonda ham, kompyuterda ham moslashadi.

## Papka strukturasi

```
pro-ai-studio/
├── server.js              backend (Express + MongoDB, yagona kirish nuqtasi)
├── package.json
├── .env.example           kalitlar namunasi (.env ni GitHub'ga yuklamang)
├── .gitignore
├── README.md
└── public/                frontend (server shu papkani xizmat qiladi)
    ├── index.html         sahifa tuzilmasi: kirish + 4 bo'lim
    ├── css/
    │   └── style.css      dizayn (ranglar, glass, responsive)
    └── js/
        ├── core.js        API, kirish, bo'limlar almashtirgichi, limit ko'rsatkichi
        ├── render.js      matn (markdown), kod ranglash, rasm/video kartalari
        ├── chat.js        AI Chat & Kod (oqimli javob, suhbat tarixi)
        ├── studio.js      Foto Studio va Video Studio
        ├── projects.js    Mening loyihalarim
        └── main.js        ishga tushirish
```

## Ishga tushirish

1. Node.js 18+ kerak.
2. `npm install`
3. `.env.example` ni `.env` deb nusxalang, `JWT_SECRET`, `MONGO_URI` va chat kalitini kiriting: `ANTHROPIC_API_KEY` (Claude) yoki `GEMINI_API_KEY` (Gemini). Tanlov `CHAT_PROVIDER` bilan.
4. `npm start`, so'ng `http://localhost:3000`.

## Frontend ishlatadigan API

| Yo'l | Vazifasi | Holati |
|---|---|---|
| `POST /api/register`, `POST /api/login` | Kirish | tayyor |
| `POST /api/chat` | Chat, oqimli javob (SSE) | tayyor |
| `GET /api/conversations`, `GET/DELETE /api/conversations/:id` | Suhbatlar tarixi | tayyor |
| `GET /api/gallery`, `DELETE /api/media/:id`, `GET /api/media/:id` | Galereya, holat so'rash | tayyor |
| `GET /api/me` | Ism, kreditlar, Pro holati, amallar narxi | tayyor |
| `POST /api/image` `{prompt, size}` | Foto Studio | tayyor (OPENAI_API_KEY kerak) |
| `POST /api/video` `{prompt, ratio, duration}` | Video Studio | tayyor (RUNWAY_API_KEY kerak) |
| `POST /api/enhance` `{kind, prompt}` | Promptni yaxshilash (1 chat krediti) | tayyor |
| `POST /api/admin/grant` `{email, credits?, proDays?}` | Kredit qo'shish / Pro berish | tayyor (faqat ADMIN_EMAILS) |
| `POST /api/build-app` `{prompt, current?}` | Ilova (HTML) yaratish, 3 kredit | tayyor |
| `POST /api/preview` `{html}`, `GET /preview/:id` | Izolyatsiya qilingan jonli preview | tayyor |
| `POST /api/voucher/redeem` `{code}` | Vaucher kodini faollashtirish | tayyor |
| `POST /api/admin/vouchers` `{credits?, proDays?, count}` | Vaucher kodlari yaratish (admin) | tayyor |

## Kredit va Pro

- Yangi foydalanuvchi `FREE_CREDITS` (50) kredit oladi. Chat xabari, rasm va video kredit yechadi (`COST_*`).
- Kredit atomik yechiladi, amal muvaffaqiyatsiz bo'lsa qaytariladi. Yetmasa server 402 qaytaradi.
- Pro faqat `isPro` va `proExpiresAt` kelajakda bo'lsa faol; Pro narxlari `PRO_DISCOUNT` bo'yicha arzonlashadi.
- To'lov tizimi ulanmagan: Pro va kreditni administrator `POST /api/admin/grant` bilan beradi yoki `POST /api/admin/vouchers` bilan bir martalik kodlar yaratadi, foydalanuvchi ularni «Vaucher kiritish» tugmasi orqali faollashtiradi.
- Sxemada `password` va unikal `email` ham bor (kirish uchun zarur), siz yuborgan maydonlar saqlangan.

## Video haqida

Hozir video Runway orqali ishlaydi (tekshirilgan). Gemini API'dagi Veo modellari o'chirilgan, Google uchun alohida
adapter keyin qo'shiladi. Bitta klip 2-10 soniya; 15 soniyalik klip uchun bir nechta klipni ulash kerak.

## Chat provayderi

`CHAT_PROVIDER=claude` (standart, kaliti bor bo'lsa): chat rasm/video vositalarini o'zi chaqira oladi.
`CHAT_PROVIDER=gemini`: chat va kod Gemini orqali (`GEMINI_MODEL`, standart `gemini-3.8-flash`); rasm va video
yon paneldagi Foto va Video Studio'dan bajariladi. Promptni yaxshilash va ilova yaratish ham tanlangan provayder orqali ishlaydi.
Google modellari tez-tez almashadi: model o'chsa, `GEMINI_MODEL` ni yangisiga o'zgartiring.
