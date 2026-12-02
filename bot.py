"""
Manga/Manhwa -> O'zbek tarjimon Telegram boti (MVP)

Imkoniyatlar:
  - PDF va rasm (JPG/PNG/WEBP) qabul qiladi
  - Gemini yoki Claude (vision) orqali pufakchalarni topadi va o'zbekchaga tarjima qiladi
  - Eski matnni oqartirib, o'zbekcha matnni joylashtiradi
  - Natijani PDF (yoki rasm) qilib qaytaradi
  - Kunlik bepul limit + Telegram Stars orqali sahifa paketlari
  - Personaj ismlari uchun avtomatik lug'at (bitta fayl ichida izchillik)

Ishga tushirish:  python bot.py
"""
import asyncio
import base64
import html
import io
import json
import logging
import os
import sqlite3
import time
from datetime import date

import pymupdf as fitz  # PyMuPDF
from aiogram import BaseMiddleware, Bot, Dispatcher, F, Router
from aiogram.client.session.aiohttp import AiohttpSession
from aiogram.filters import Command, CommandStart
from aiogram.types import (
    BufferedInputFile,
    CallbackQuery,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    LabeledPrice,
    Message,
    BotCommand,
    MenuButtonWebApp,
    WebAppInfo,
    KeyboardButton,
    PreCheckoutQuery,
    ReplyKeyboardMarkup,
)
from anthropic import AsyncAnthropic
from dotenv import load_dotenv
from PIL import Image, ImageDraw, ImageFont

load_dotenv()
logging.basicConfig(level=logging.INFO)
log = logging.getLogger("mangabot")

# ----------------------------- SOZLAMALAR -----------------------------
BOT_TOKEN = os.environ["BOT_TOKEN"]
ANTHROPIC_API_KEY = os.getenv("ANTHROPIC_API_KEY", "")
GEMINI_API_KEY = os.getenv("GEMINI_API_KEY", "")
# Gemini modellar ketma-ketligi: birinchisi ishlamasa keyingisi sinaladi
GEMINI_MODELS = [
    m.strip()
    for m in os.getenv("GEMINI_MODELS", "gemini-3.5-flash,gemini-3.1-flash-lite,gemini-2.5-flash").split(",")
    if m.strip()
]
MODEL = os.getenv("MODEL", "claude-sonnet-5-5")
FONT_PATH = os.getenv("FONT_PATH", "")  # Masalan: fonts/ComicNeue-Bold.ttf
FREE_PAGES_PER_DAY = int(os.getenv("FREE_PAGES_PER_DAY", "3"))
MAX_PAGES_PER_FILE = int(os.getenv("MAX_PAGES_PER_FILE", "30"))
ADMIN_IDS = {int(x) for x in os.getenv("ADMIN_IDS", "").split(",") if x.strip()}
AD_TEXT = os.getenv("AD_TEXT", "")  # Bepul foydalanuvchilarga natijadan keyin ko'rsatiladi
DB_PATH = os.getenv("DB_PATH", "bot.db")
WEB_URL = os.getenv("WEB_URL", "")  # veb-sahifa havolasi (ixtiyoriy)
WEBAPP_URL = os.getenv("WEBAPP_URL", "").rstrip("/")  # Mini App uchun HTTPS manzil
PORT = int(os.getenv("PORT", "8080"))
PAYMENT_PROVIDER_TOKEN = os.getenv("PAYMENT_PROVIDER_TOKEN", "")  # Click/GlobalPay tokeni (soʻm uchun)
PREMIUM_PAGES_PER_DAY = int(os.getenv("PREMIUM_PAGES_PER_DAY", "30"))
SUB_DAYS = 30
SUB_STARS = int(os.getenv("SUB_STARS", "250"))
UZS_PRICES = {"p20": 9000, "p60": 24000, "p150": 55000, "sub30": int(os.getenv("SUB_UZS", "29000"))}
_keepalive_task = None
_bot = None  # joriy Bot obyekti (Mini App xabar yuborishi uchun)

# Telegram Stars paketlari: id -> (sahifalar soni, stars narxi)
PACKS = {
    "p20": (20, 50),
    "p60": (60, 130),
    "p150": (150, 300),
}

SEND_W = 1400  # Claude'ga yuboriladigan rasm kengligi/balandligi chegarasi (px)
SOURCE_LANG_HINT = "Japanese, Korean, Chinese or English"

client = AsyncAnthropic(api_key=ANTHROPIC_API_KEY) if ANTHROPIC_API_KEY not in ("", "test") else None
gclient = None
if GEMINI_API_KEY:
    from google import genai
    from google.genai import types as gtypes

    gclient = genai.Client(api_key=GEMINI_API_KEY)
router = Router()
active_users: set[int] = set()
MAX_JOBS = int(os.getenv("MAX_PARALLEL_JOBS", "3"))
job_slots = asyncio.Semaphore(MAX_JOBS)
RUNNING = 0  # hozir tarjima qilinayotgan fayllar
QUEUED = 0   # navbatda kutayotganlar

# ----------------------------- BAZA -----------------------------
db = sqlite3.connect(DB_PATH, check_same_thread=False)
db.execute(
    """CREATE TABLE IF NOT EXISTS users(
        id INTEGER PRIMARY KEY,
        credits INTEGER NOT NULL DEFAULT 0,
        free_used INTEGER NOT NULL DEFAULT 0,
        free_day TEXT NOT NULL DEFAULT '',
        total_pages INTEGER NOT NULL DEFAULT 0
    )"""
)
db.execute(
    """CREATE TABLE IF NOT EXISTS payments(
        charge_id TEXT PRIMARY KEY,
        user_id INTEGER, stars INTEGER, pages INTEGER, ts INTEGER
    )"""
)
db.commit()


for _sql in (
    "ALTER TABLE users ADD COLUMN sub_until INTEGER NOT NULL DEFAULT 0",
    "ALTER TABLE users ADD COLUMN name TEXT NOT NULL DEFAULT ''",
    "ALTER TABLE users ADD COLUMN banned INTEGER NOT NULL DEFAULT 0",
    "ALTER TABLE users ADD COLUMN last_seen INTEGER NOT NULL DEFAULT 0",
    "ALTER TABLE payments ADD COLUMN currency TEXT NOT NULL DEFAULT 'XTR'",
):
    try:
        db.execute(_sql)
    except sqlite3.OperationalError:
        pass
db.commit()


def get_balance(uid: int) -> tuple[int, int]:
    """(pullik kreditlar, bugungi qolgan bepul sahifalar)"""
    today = date.today().isoformat()
    db.execute("INSERT OR IGNORE INTO users(id) VALUES(?)", (uid,))
    db.execute(
        "UPDATE users SET free_used=0, free_day=? WHERE id=? AND free_day<>?",
        (today, uid, today),
    )
    db.commit()
    credits, free_used, sub_until = db.execute(
        "SELECT credits, free_used, sub_until FROM users WHERE id=?", (uid,)
    ).fetchone()
    limit = PREMIUM_PAGES_PER_DAY if sub_until > time.time() else FREE_PAGES_PER_DAY
    return credits, max(0, limit - free_used)


def consume(uid: int, pages: int) -> None:
    credits, free_left = get_balance(uid)
    use_free = min(pages, free_left)
    use_paid = pages - use_free
    db.execute(
        "UPDATE users SET free_used=free_used+?, credits=credits-?, total_pages=total_pages+? WHERE id=?",
        (use_free, use_paid, pages, uid),
    )
    db.commit()


def add_credits(uid: int, pages: int) -> None:
    get_balance(uid)
    db.execute("UPDATE users SET credits=credits+? WHERE id=?", (pages, uid))
    db.commit()


# ----------------------------- TARJIMA -----------------------------
SYSTEM_PROMPT = """You are an expert manga/manhwa/comic localizer translating into UZBEK (Latin script).
You receive ONE comic page image. The source language may be Japanese, Korean, Chinese or English.

STEP 1. Find EVERY piece of dialogue text on the page: speech bubbles, thought bubbles, and narration/caption
boxes of any shape or color. Go panel by panel so that nothing is skipped, even small or already-translated-looking
text. Ignore pure sound effects, watermarks and page numbers.
STEP 2. Translate each into natural, lively, spoken Uzbek that matches the speaker's tone. Keep it SHORT so it fits.

Rules:
- Modern Uzbek Latin alphabet. For o' and g' use the characters oʻ and gʻ (U+02BB).
- Keep character names consistent. Use the provided glossary; add NEW proper names you see.
- Reading order: Japanese manga is right-to-left, manhwa/manhua left-to-right, top-to-bottom.

For every text item return:
- "box_2d": [ymin, xmin, ymax, xmax], normalized to 0-1000 relative to the full image height and width.
  It must be the whole blank INSIDE area of the bubble or caption box that holds the text (inside its outline,
  not including the outline), so that erasing it removes the old text completely.
- "shape": "ellipse" for round/oval bubbles and clouds, "rect" for rectangular boxes.
- "src": the original text (short). "text": the Uzbek translation.

Return ONLY valid JSON, no markdown:
{"names": {"Original name": "Uzbek spelling"},
 "bubbles": [{"box_2d": [ymin, xmin, ymax, xmax], "shape": "ellipse", "src": "...", "text": "..."}]}
If there is no text, return {"names": {}, "bubbles": []}."""


def _prep_for_model(img: Image.Image) -> tuple[bytes, float]:
    scale = min(1.0, SEND_W / max(img.size))
    small = img.resize((int(img.width * scale), int(img.height * scale)), Image.LANCZOS) if scale < 1 else img
    buf = io.BytesIO()
    small.convert("RGB").save(buf, "JPEG", quality=88)
    return buf.getvalue(), scale


def _parse_json(text: str) -> dict:
    a, b = text.find("{"), text.rfind("}")
    if a == -1 or b == -1:
        raise ValueError("JSON topilmadi")
    return json.loads(text[a : b + 1])


_think_off_ok: dict[str, bool] = {}


async def _gen(model: str, jpeg: bytes, user_text: str, think_off: bool) -> str:
    cfg = dict(system_instruction=SYSTEM_PROMPT, response_mime_type="application/json", temperature=0.2)
    if think_off:
        cfg["thinking_config"] = gtypes.ThinkingConfig(thinking_budget=0)  # tezroq javob
    r = await gclient.aio.models.generate_content(
        model=model,
        contents=[gtypes.Part.from_bytes(data=jpeg, mime_type="image/jpeg"), user_text],
        config=gtypes.GenerateContentConfig(**cfg),
    )
    return r.text or ""


async def _ask_gemini(jpeg: bytes, user_text: str) -> str:
    last: Exception | None = None
    for model in GEMINI_MODELS:
        for think_off in ((True, False) if _think_off_ok.get(model, True) else (False,)):
            try:
                out = await _gen(model, jpeg, user_text, think_off)
                if think_off:
                    _think_off_ok[model] = True
                return out
            except Exception as e:  # noqa: BLE001
                log.warning("Gemini %s (thinking_off=%s) xato: %s", model, think_off, e)
                last = e
                if think_off and "think" in str(e).lower():
                    _think_off_ok[model] = False
                    continue
                break
    raise last or RuntimeError("Gemini javob bermadi")


async def _ask_claude(jpeg: bytes, user_text: str) -> str:
    resp = await client.messages.create(
        model=MODEL,
        max_tokens=3000,
        system=SYSTEM_PROMPT,
        messages=[
            {
                "role": "user",
                "content": [
                    {
                        "type": "image",
                        "source": {
                            "type": "base64",
                            "media_type": "image/jpeg",
                            "data": base64.b64encode(jpeg).decode(),
                        },
                    },
                    {"type": "text", "text": user_text},
                ],
            }
        ],
    )
    return "".join(b.text for b in resp.content if b.type == "text")


async def translate_page(img: Image.Image, glossary: dict) -> tuple[list[dict], dict]:
    if not gclient and not client:
        raise RuntimeError("API kalit yo'q (.env ga GEMINI_API_KEY yoki ANTHROPIC_API_KEY yozing)")
    jpeg, scale = _prep_for_model(img)
    w, h = int(img.width * scale), int(img.height * scale)
    user_text = (
        f"Image size: {w}x{h}px.\n"
        f"Glossary so far: {json.dumps(glossary, ensure_ascii=False)}\n"
        "Translate this page."
    )
    for attempt in range(3):
        try:
            raw = await (_ask_gemini(jpeg, user_text) if gclient else _ask_claude(jpeg, user_text))
            data = _parse_json(raw)
            bubbles = []
            for bb in data.get("bubbles", []):
                y0, x0, y1, x1 = bb["box_2d"]
                bubbles.append(
                    {
                        "box": [x0 / 1000 * img.width, y0 / 1000 * img.height, x1 / 1000 * img.width, y1 / 1000 * img.height],
                        "shape": bb.get("shape", "rect"),
                        "text": str(bb["text"]).strip(),
                    }
                )
            return bubbles, data.get("names", {}) or {}
        except Exception as e:  # noqa: BLE001
            log.warning("Tarjima urinish %s xato: %s", attempt + 1, e)
            await asyncio.sleep(2 * (attempt + 1))
    raise RuntimeError("Tarjima amalga oshmadi")


# ----------------------------- RASMGA JOYLASH -----------------------------
def _font(size: int) -> ImageFont.FreeTypeFont:
    candidates = [
        FONT_PATH,
        "fonts/ComicNeue-Bold.ttf",
        "fonts/DejaVuSans-Bold.ttf",
        "/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf",
        "DejaVuSans-Bold.ttf",
        "arialbd.ttf",
    ]
    for p in candidates:
        if p:
            try:
                return ImageFont.truetype(p, size)
            except OSError:
                continue
    try:
        return ImageFont.load_default(size)
    except TypeError:
        return ImageFont.load_default()


def _wrap(draw: ImageDraw.ImageDraw, text: str, font, max_w: int) -> list[str]:
    lines, cur = [], ""
    for word in text.split():
        trial = f"{cur} {word}".strip()
        if draw.textlength(trial, font=font) <= max_w:
            cur = trial
        else:
            if cur:
                lines.append(cur)
            cur = word
    if cur:
        lines.append(cur)
    return lines


def _bg_color(img: Image.Image, box) -> tuple[int, int, int]:
    x0, y0, x1, y1 = (int(v) for v in box)
    crop = img.crop((max(0, x0), max(0, y0), min(img.width, x1), min(img.height, y1))).convert("RGB")
    if crop.width < 2 or crop.height < 2:
        return (255, 255, 255)
    small = crop.resize((32, 32), Image.NEAREST).quantize(colors=6).convert("RGB")
    colors = small.getcolors(2000) or [(1, (255, 255, 255))]
    return max(colors, key=lambda c: c[0])[1]


def render_page(img: Image.Image, bubbles: list[dict]) -> Image.Image:
    out = img.convert("RGB").copy()
    draw = ImageDraw.Draw(out)
    max_size = max(18, int(img.width * 0.04))

    for b in bubbles:
        x0, y0, x1, y1 = b["box"]
        x0, y0, x1, y1 = max(0, x0), max(0, y0), min(out.width, x1), min(out.height, y1)
        if x1 - x0 < 20 or y1 - y0 < 20 or not b["text"]:
            continue
        w, h = x1 - x0, y1 - y0
        bg = _bg_color(img, (x0 + w * .15, y0 + h * .15, x1 - w * .15, y1 - h * .15))
        fg = (0, 0, 0) if sum(bg) / 3 > 128 else (255, 255, 255)

        if b.get("shape") == "ellipse":
            draw.ellipse([x0 + 2, y0 + 2, x1 - 2, y1 - 2], fill=bg)
            bw, bh = w * 0.74, h * 0.66
        else:
            draw.rounded_rectangle([x0 + 2, y0 + 2, x1 - 2, y1 - 2], radius=8, fill=bg)
            bw, bh = w * 0.92, h * 0.88

        chosen, lines = _font(9), []
        for size in range(max_size, 8, -1):
            f = _font(size)
            ls = _wrap(draw, b["text"], f, int(bw))
            if len(ls) * size * 1.15 <= bh and all(draw.textlength(l, font=f) <= bw for l in ls):
                chosen, lines = f, ls
                break
        else:
            lines = _wrap(draw, b["text"], chosen, int(bw))

        lh = chosen.size * 1.15
        y = (y0 + y1) / 2 - lh * len(lines) / 2
        for line in lines:
            tw = draw.textlength(line, font=chosen)
            draw.text(((x0 + x1) / 2 - tw / 2, y), line, font=chosen, fill=fg)
            y += lh
    return out


# ----------------------------- FAYLNI O'QISH -----------------------------
def pdf_to_images(data: bytes, limit: int) -> tuple[list[Image.Image], int]:
    doc = fitz.open(stream=data, filetype="pdf")
    total = doc.page_count
    imgs = []
    for i in range(min(total, limit)):
        page = doc[i]
        zoom = max(0.5, min(3.0, 2000 / max(page.rect.width, page.rect.height)))
        pix = page.get_pixmap(matrix=fitz.Matrix(zoom, zoom), alpha=False)
        imgs.append(Image.frombytes("RGB", (pix.width, pix.height), pix.samples))
    return imgs, total


def images_to_pdf(pages: list[Image.Image]) -> bytes:
    buf = io.BytesIO()
    pages[0].save(buf, "PDF", save_all=True, append_images=pages[1:], resolution=100)
    return buf.getvalue()


# ----------------------------- ASOSIY ISH -----------------------------
async def process(message: Message, images: list[Image.Image], total_in_file: int, as_pdf: bool):
    global QUEUED, RUNNING
    uid = message.from_user.id
    status = await message.answer(f"⏳ <b>Tarjima boshlandi</b>\n{bar(0, len(images))}  0/{len(images)}", parse_mode="HTML")
    glossary: dict = {}
    results: list = [None] * len(images)
    translated = 0
    done = 0
    sem = asyncio.Semaphore(int(os.getenv("PAGE_CONCURRENCY", "4")))

    async def work(i: int, gl: dict) -> dict:
        nonlocal translated, done
        names: dict = {}
        async with sem:
            try:
                bubbles, names = await translate_page(images[i], gl)
                results[i] = await asyncio.to_thread(render_page, images[i], bubbles)
                translated += 1
            except Exception as e:  # noqa: BLE001
                log.error("Sahifa %s xato: %s", i + 1, e)
                results[i] = images[i]  # xato bo'lsa asl sahifa qoladi, kredit yechilmaydi
        done += 1
        if done % 2 == 0 or done == len(images):
            try:
                await status.edit_text(
                    f"⏳ <b>Tarjima qilinmoqda</b>\n{bar(done, len(images))}  {done}/{len(images)}", parse_mode="HTML"
                )
            except Exception:  # noqa: BLE001
                pass
        return names

    QUEUED += 1
    if job_slots.locked():
        try:
            await status.edit_text("⏳ <b>Navbatdasiz.</b> Hozir band, tez orada boshlanadi…", parse_mode="HTML")
        except Exception:  # noqa: BLE001
            pass
    async with job_slots:
        QUEUED -= 1
        RUNNING += 1
        try:
            glossary.update(await work(0, glossary))  # birinchi sahifa: ismlar lug'ati uchun
            if len(images) > 1:
                await asyncio.gather(*(work(i, dict(glossary)) for i in range(1, len(images))))
        finally:
            RUNNING -= 1

    if translated:
        consume(uid, translated)

    if as_pdf or len(results) > 1:
        pdf = await asyncio.to_thread(images_to_pdf, results)
        await message.answer_document(
            BufferedInputFile(pdf, filename="tarjima_uz.pdf"),
            caption=f"✅ Tayyor! {translated}/{len(images)} sahifa tarjima qilindi.",
        )
    else:
        buf = io.BytesIO()
        results[0].save(buf, "PNG")
        await message.answer_document(
            BufferedInputFile(buf.getvalue(), filename="tarjima_uz.png"),
            caption="✅ Tayyor!",
        )
    await status.delete()

    if total_in_file > len(images):
        await message.answer(
            f"ℹ️ Faylda {total_in_file} sahifa bor edi, limit sababli faqat {len(images)} tasi tarjima qilindi. "
            f"Kredit olish: /buy"
        )
    credits, free_left = get_balance(uid)
    if credits == 0 and AD_TEXT:
        await message.answer(AD_TEXT)
    await message.answer(f"💳 Qoldi: {free_left} bepul (bugun) + {credits} kredit")


def err_text(e: Exception) -> str:
    if isinstance(e, (asyncio.TimeoutError, TimeoutError)):
        return "Internet sekin yoki uzilib qoldi. Birozdan keyin qayta yuboring."
    return f"{type(e).__name__}: {e}" if str(e) else type(e).__name__


async def download_retry(bot: Bot, obj, buf: io.BytesIO, tries: int = 3) -> None:
    for i in range(tries):
        try:
            buf.seek(0)
            buf.truncate()
            await bot.download(obj, destination=buf)
            return
        except Exception as e:  # noqa: BLE001
            if i == tries - 1:
                raise
            log.warning("Yuklab olish %s-urinish xato: %s", i + 1, e)
            await asyncio.sleep(2)


async def get_limit(uid: int) -> int:
    credits, free_left = get_balance(uid)
    return min(MAX_PAGES_PER_FILE, credits + free_left)


def bar(done: int, total: int, n: int = 10) -> str:
    filled = int(n * done / max(total, 1))
    return "▰" * filled + "▱" * (n - filled)


def main_menu() -> ReplyKeyboardMarkup:
    return ReplyKeyboardMarkup(
        keyboard=[
            [KeyboardButton(text="📄 Tarjima qilish")],
            [KeyboardButton(text="💳 Balans"), KeyboardButton(text="⭐ Sahifa olish")],
            [KeyboardButton(text="ℹ️ Yordam")],
        ]
        + ([[KeyboardButton(text="📱 Ilovani ochish", web_app=WebAppInfo(url=WEBAPP_URL + "/app"))]] if WEBAPP_URL else []),
        resize_keyboard=True,
        input_field_placeholder="PDF yoki rasm yuboring…",
    )


HELP_TEXT = (
    "<b>Qanday ishlaydi?</b>\n\n"
    "1️⃣ PDF yoki manga sahifasi rasmini yuboring\n"
    "2️⃣ AI pufakchalarni topib, oʻzbekchaga tarjima qiladi\n"
    "3️⃣ Tayyor PDF ni qaytarib oladi\n\n"
    f"🎁 Har kuni <b>{FREE_PAGES_PER_DAY}</b> sahifa bepul\n"
    "⭐ Koʻproq kerak boʻlsa — /buy\n\n"
    "<i>Faqat oʻzingizga tegishli yoki tarjima qilishga ruxsat berilgan fayllarni yuboring.</i>"
)


@router.message(CommandStart())
async def cmd_start(m: Message):
    credits, free_left = get_balance(m.from_user.id)
    db.execute("UPDATE users SET name=? WHERE id=?", (m.from_user.full_name[:60], m.from_user.id))
    db.commit()
    rows = []
    if WEBAPP_URL:
        rows.append([InlineKeyboardButton(text="📱 Ilovani ochish", web_app=WebAppInfo(url=WEBAPP_URL + "/app"))])
    if WEB_URL:
        rows.append([InlineKeyboardButton(text="🌐 Veb-sahifa", url=WEB_URL)])
    await m.answer(
        f"👋 <b>Salom, {m.from_user.first_name}!</b>\n\n"
        "Men <b>manga va manhwa</b> sahifalarini oʻzbek tiliga tarjima qilaman.\n\n"
        "📎 Menga <b>PDF</b> yoki <b>rasm</b> yuboring, qolganini oʻzim bajaraman.\n\n"
        f"🎁 Bugun bepul: <b>{free_left}</b> sahifa\n"
        f"💎 Kreditlar: <b>{credits}</b> sahifa",
        parse_mode="HTML",
        reply_markup=main_menu(),
    )
    if rows:
        await m.answer("Batafsil maʼlumot:", reply_markup=InlineKeyboardMarkup(inline_keyboard=rows))


@router.message(Command("help"))
@router.message(F.text == "ℹ️ Yordam")
async def cmd_help(m: Message):
    await m.answer(HELP_TEXT, parse_mode="HTML", reply_markup=main_menu())


@router.message(F.text == "📄 Tarjima qilish")
async def menu_translate(m: Message):
    await m.answer("📎 Manga sahifasi <b>rasmini</b> yoki <b>PDF</b> faylni yuboring.", parse_mode="HTML")


@router.message(Command("paysupport"))
async def cmd_paysupport(m: Message):
    await m.answer("💬 Toʻlov bilan bogʻliq savol boʻlsa, toʻlov vaqti va summani yozib yuboring, yordam beramiz.")


@router.message(Command("terms"))
async def cmd_terms(m: Message):
    await m.answer("📜 Xizmatdan faqat oʻzingizga tegishli yoki ruxsat berilgan fayllar uchun foydalaning. Sahifalar toʻlovdan keyin qaytarilmaydi.")


@router.message(Command("balance"))
@router.message(F.text == "💳 Balans")
async def cmd_balance(m: Message):
    credits, free_left = get_balance(m.from_user.id)
    await m.answer(f"💳 Bugungi bepul: {free_left}\nKreditlar: {credits} sahifa")


ITEMS = {k: (f"{v[0]} sahifa", v[1]) for k, v in PACKS.items()}
ITEMS["sub30"] = (f"Obuna {SUB_DAYS} kun ({PREMIUM_PAGES_PER_DAY} sahifa/kun)", SUB_STARS)


def money(n: int) -> str:
    return f"{n:,}".replace(",", " ")


async def make_invoice(uid: int, item: str, method: str) -> str:
    if item not in ITEMS:
        raise KeyError(item)
    label, stars = ITEMS[item]
    common = dict(title=label, description=f"MangaUz: {label}", payload=f"{item}:{uid}")
    if method == "uzs":
        if not PAYMENT_PROVIDER_TOKEN:
            raise ValueError("soʻm toʻlovi yoqilmagan")
        return await _bot.create_invoice_link(
            provider_token=PAYMENT_PROVIDER_TOKEN,
            currency="UZS",
            prices=[LabeledPrice(label=label, amount=UZS_PRICES[item] * 100)],
            **common,
        )
    return await _bot.create_invoice_link(
        currency="XTR", prices=[LabeledPrice(label=label, amount=stars)], **common
    )


@router.message(Command("buy"))
@router.message(F.text == "⭐ Sahifa olish")
async def cmd_buy(m: Message):
    rows = []
    for item, (label, stars) in ITEMS.items():
        row = [InlineKeyboardButton(text=f"{label} · {stars} ⭐", callback_data=f"buy:{item}:stars")]
        if PAYMENT_PROVIDER_TOKEN:
            row.append(InlineKeyboardButton(text=f"💳 {money(UZS_PRICES[item])} soʻm", callback_data=f"buy:{item}:uzs"))
        rows.append(row)
    await m.answer("💎 <b>Tarif tanlang:</b>", parse_mode="HTML", reply_markup=InlineKeyboardMarkup(inline_keyboard=rows))


@router.callback_query(F.data.startswith("buy:"))
async def cb_buy(c: CallbackQuery):
    _, item, method = c.data.split(":")
    try:
        link = await make_invoice(c.from_user.id, item, method)
    except (KeyError, ValueError):
        return await c.answer("Bu usul hozircha mavjud emas", show_alert=True)
    await c.message.answer(
        "Toʻlash uchun tugmani bosing:",
        reply_markup=InlineKeyboardMarkup(inline_keyboard=[[InlineKeyboardButton(text="💳 Toʻlash", url=link)]]),
    )
    await c.answer()


@router.pre_checkout_query()
async def pre_checkout(q: PreCheckoutQuery):
    await q.answer(ok=True)


@router.message(F.successful_payment)
async def paid(m: Message):
    sp = m.successful_payment
    item = sp.invoice_payload.split(":")[0]
    if db.execute("SELECT 1 FROM payments WHERE charge_id=?", (sp.telegram_payment_charge_id,)).fetchone():
        return
    uid = m.from_user.id
    amount = sp.total_amount // 100 if sp.currency == "UZS" else sp.total_amount
    pages = PACKS[item][0] if item in PACKS else 0
    get_balance(uid)
    db.execute(
        "INSERT INTO payments(charge_id,user_id,stars,pages,ts,currency) VALUES(?,?,?,?,?,?)",
        (sp.telegram_payment_charge_id, uid, amount, pages, int(time.time()), sp.currency),
    )
    if item == "sub30":
        db.execute(
            "UPDATE users SET sub_until=MAX(sub_until,?)+? WHERE id=?", (int(time.time()), SUB_DAYS * 86400, uid)
        )
        text = f"✅ Obuna faollashdi! {SUB_DAYS} kun davomida kuniga {PREMIUM_PAGES_PER_DAY} sahifa bepul."
    else:
        db.execute("UPDATE users SET credits=credits+? WHERE id=?", (pages, uid))
        text = f"✅ Toʻlov qabul qilindi! +{pages} sahifa qoʻshildi."
    db.commit()
    await m.answer(text)


class Track(BaseMiddleware):
    """Oxirgi faollikni yozadi va ban qilinganlarni o'tkazmaydi."""

    async def __call__(self, handler, event, data):
        u = data.get("event_from_user")
        if u:
            get_balance(u.id)
            banned = db.execute("SELECT banned FROM users WHERE id=?", (u.id,)).fetchone()[0]
            if banned and u.id not in ADMIN_IDS:
                return None
            db.execute("UPDATE users SET last_seen=? WHERE id=?", (int(time.time()), u.id))
            db.commit()
        return await handler(event, data)


router.message.outer_middleware(Track())
router.callback_query.outer_middleware(Track())
_bg_tasks: set = set()


def _q(sql: str, *args) -> int:
    return db.execute(sql, args).fetchone()[0] or 0


def live_text() -> str:
    now = int(time.time())
    return (
        f"🟢 Hozir onlayn (5 daq): <b>{_q('SELECT COUNT(*) FROM users WHERE last_seen>?', now - 300)}</b>\n"
        f"⚙️ Tarjima ketmoqda: <b>{RUNNING}/{MAX_JOBS}</b>\n"
        f"⏳ Navbatda: <b>{QUEUED}</b>"
    )


def stats_text() -> str:
    now = int(time.time())
    users = _q("SELECT COUNT(*) FROM users")
    active24 = _q("SELECT COUNT(*) FROM users WHERE last_seen>?", now - 86400)
    pages = _q("SELECT SUM(total_pages) FROM users")
    subs = _q("SELECT COUNT(*) FROM users WHERE sub_until>?", now)
    stars = _q("SELECT SUM(stars) FROM payments WHERE currency=?", "XTR")
    uzs = _q("SELECT SUM(stars) FROM payments WHERE currency=?", "UZS")
    banned = _q("SELECT COUNT(*) FROM users WHERE banned=1")
    return (
        "📊 <b>Statistika</b>\n\n"
        f"👥 Foydalanuvchilar: <b>{users}</b>\n"
        f"🕐 24 soatda faol: <b>{active24}</b>\n"
        f"📄 Tarjima qilingan sahifalar: <b>{pages}</b>\n"
        f"💎 Faol obunalar: <b>{subs}</b>\n"
        f"⭐ Stars daromad: <b>{stars}</b>\n"
        f"💳 Soʻm daromad: <b>{uzs}</b>\n"
        f"🚫 Ban qilinganlar: <b>{banned}</b>\n\n"
        + live_text()
    )


def top_text() -> str:
    rows = db.execute("SELECT id,name,total_pages,credits FROM users ORDER BY total_pages DESC LIMIT 10").fetchall()
    lines = [f"{i}. {html.escape(n or '—')} · <code>{uid}</code> · {p} sah. · {c} kr" for i, (uid, n, p, c) in enumerate(rows, 1)]
    return "👥 <b>Top foydalanuvchilar</b>\n\n" + ("\n".join(lines) or "Hali yoʻq")


def pay_text() -> str:
    rows = db.execute("SELECT user_id,stars,currency,pages,ts FROM payments ORDER BY ts DESC LIMIT 10").fetchall()
    lines = [
        f"{time.strftime('%d.%m %H:%M', time.localtime(ts))} · <code>{uid}</code> · {amt} {'⭐' if cur == 'XTR' else 'soʻm'}"
        for uid, amt, cur, pg, ts in rows
    ]
    return "💰 <b>Soʻnggi toʻlovlar</b>\n\n" + ("\n".join(lines) or "Hali yoʻq")


def admin_kb() -> InlineKeyboardMarkup:
    b = lambda t, d: InlineKeyboardButton(text=t, callback_data=f"adm:{d}")  # noqa: E731
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [b("📊 Statistika", "stats"), b("🟢 Hozir faol", "live")],
            [b("👥 Top foydalanuvchilar", "top"), b("💰 Toʻlovlar", "pay")],
            [b("📣 Xabar yuborish", "bc"), b("🚫 Ban / Unban", "ban")],
            [b("➕ Kredit berish", "grant")],
        ]
    )


HELP_ADMIN = {
    "bc": "📣 Hammaga xabar:\n<code>/broadcast Xabar matni</code>",
    "ban": "🚫 Ban qilish: <code>/ban 123456789</code>\n✅ Qaytarish: <code>/unban 123456789</code>",
    "grant": "➕ Kredit berish:\n<code>/grant 123456789 10</code>",
}


@router.message(Command("admin"))
async def cmd_admin(m: Message):
    if m.from_user.id not in ADMIN_IDS:
        return
    await m.answer("🛠 <b>Admin panel</b>\n\n" + live_text(), parse_mode="HTML", reply_markup=admin_kb())


@router.callback_query(F.data.startswith("adm:"))
async def cb_admin(c: CallbackQuery):
    if c.from_user.id not in ADMIN_IDS:
        return await c.answer("Ruxsat yoʻq", show_alert=True)
    act = c.data.split(":")[1]
    texts = {"stats": stats_text, "live": live_text, "top": top_text, "pay": pay_text}
    text = texts[act]() if act in texts else HELP_ADMIN.get(act, "")
    try:
        await c.message.edit_text(text, parse_mode="HTML", reply_markup=admin_kb())
    except Exception:  # noqa: BLE001  (matn o'zgarmagan bo'lsa)
        pass
    await c.answer()


@router.message(Command("broadcast"))
async def cmd_broadcast(m: Message):
    if m.from_user.id not in ADMIN_IDS:
        return
    parts = (m.text or "").split(maxsplit=1)
    if len(parts) < 2:
        return await m.answer("Format: /broadcast Xabar matni")
    ids = [r[0] for r in db.execute("SELECT id FROM users WHERE banned=0")]
    await m.answer(f"📣 {len(ids)} ta foydalanuvchiga yuborilmoqda…")

    async def run():
        sent = 0
        for uid in ids:
            try:
                await m.bot.send_message(uid, parts[1])
                sent += 1
            except Exception:  # noqa: BLE001
                pass
            await asyncio.sleep(0.05)
        await m.answer(f"✅ Yuborildi: {sent}/{len(ids)}")

    t = asyncio.create_task(run())
    _bg_tasks.add(t)
    t.add_done_callback(_bg_tasks.discard)


async def _set_ban(m: Message, value: int):
    if m.from_user.id not in ADMIN_IDS:
        return
    parts = (m.text or "").split()
    if len(parts) != 2 or not parts[1].isdigit():
        return await m.answer("Format: /ban 123456789")
    uid = int(parts[1])
    db.execute("INSERT OR IGNORE INTO users(id) VALUES(?)", (uid,))
    db.execute("UPDATE users SET banned=? WHERE id=?", (value, uid))
    db.commit()
    await m.answer("🚫 Ban qilindi" if value else "✅ Ban olib tashlandi")


@router.message(Command("ban"))
async def cmd_ban(m: Message):
    await _set_ban(m, 1)


@router.message(Command("unban"))
async def cmd_unban(m: Message):
    await _set_ban(m, 0)


@router.message(Command("grant"))
async def cmd_grant(m: Message):
    """Admin: /grant <user_id> <sahifalar>"""
    if m.from_user.id not in ADMIN_IDS:
        return
    try:
        _, uid, n = m.text.split()
        add_credits(int(uid), int(n))
        await m.answer("OK")
    except Exception:  # noqa: BLE001
        await m.answer("Format: /grant <user_id> <sahifalar>")


async def _guard(m: Message) -> int | None:
    uid = m.from_user.id
    if uid in active_users:
        await m.answer("⏳ Oldingi faylingiz hali tarjima qilinmoqda, kuting.")
        return None
    limit = await get_limit(uid)
    if limit <= 0:
        await m.answer("😔 Bugungi bepul limit tugadi. Davom etish uchun /buy")
        return None
    return limit


@router.message(F.document & (F.document.mime_type == "application/pdf"))
async def on_pdf(m: Message, bot: Bot):
    limit = await _guard(m)
    if limit is None:
        return
    if m.document.file_size and m.document.file_size > 20 * 1024 * 1024:
        return await m.answer("Fayl 20 MB dan katta. Kichikroq PDF yuboring.")
    active_users.add(m.from_user.id)
    try:
        buf = io.BytesIO()
        await download_retry(bot, m.document, buf)
        images, total = await asyncio.to_thread(pdf_to_images, buf.getvalue(), limit)
        await process(m, images, total, as_pdf=True)
    except Exception as e:  # noqa: BLE001
        log.exception("PDF xato")
        await m.answer(f"❌ Xatolik: {err_text(e)}")
    finally:
        active_users.discard(m.from_user.id)


@router.message(F.photo | (F.document & F.document.mime_type.startswith("image/")))
async def on_image(m: Message, bot: Bot):
    limit = await _guard(m)
    if limit is None:
        return
    active_users.add(m.from_user.id)
    try:
        buf = io.BytesIO()
        await download_retry(bot, m.photo[-1] if m.photo else m.document, buf)
        img = Image.open(buf).convert("RGB")
        await process(m, [img], 1, as_pdf=False)
    except Exception as e:  # noqa: BLE001
        log.exception("Rasm xato")
        await m.answer(f"❌ Xatolik: {err_text(e)}")
    finally:
        active_users.discard(m.from_user.id)


@router.message()
async def fallback(m: Message):
    await m.answer("PDF yoki rasm yuboring 📄🖼  (/start — yordam)")


async def keep_alive():
    """Render bepul rejasi 15 daqiqa so'rovsiz qolsa uxlatadi. O'z manziliga vaqti-vaqti bilan so'rov yuboramiz."""
    url = (os.getenv("RENDER_EXTERNAL_URL") or WEBAPP_URL).rstrip("/")
    if not url:
        return
    import aiohttp

    every = int(os.getenv("KEEPALIVE_SECONDS", "600"))
    while True:
        await asyncio.sleep(every)
        try:
            async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=20)) as sess:
                async with sess.get(url + "/health") as r:
                    log.info("keep-alive: %s", r.status)
        except Exception as e:  # noqa: BLE001
            log.warning("keep-alive xato: %s", e)


async def setup_profile(bot: Bot):
    try:
        await bot.set_my_commands(
            [
                BotCommand(command="start", description="Boshlash"),
                BotCommand(command="balance", description="Qoldiq sahifalar"),
                BotCommand(command="buy", description="Sahifa sotib olish ⭐"),
                BotCommand(command="help", description="Yordam"),
                BotCommand(command="paysupport", description="Toʻlov boʻyicha yordam"),
            ]
        )
        await bot.set_my_short_description("Manga va manhwa sahifalarini oʻzbekchaga tarjima qiladi 🎁 Kuniga 3 sahifa bepul")
        await bot.set_my_description(
            "📚 Manga va manhwa tarjimoni\n\nPDF yoki rasm yuboring, men uni oʻzbek tiliga tarjima qilib, tayyor PDF qaytaraman.\n\n"
            "🎁 Har kuni 3 sahifa bepul\n⭐ Koʻproq sahifa Telegram Stars orqali"
        )
        if WEBAPP_URL:
            await bot.set_chat_menu_button(
                menu_button=MenuButtonWebApp(text="Ilova", web_app=WebAppInfo(url=WEBAPP_URL + "/app"))
            )
    except Exception as e:  # noqa: BLE001
        log.warning("Profil sozlanmadi: %s", e)


async def main():
    global _bot
    try:
        from aiohttp import web

        from webapp import create_app
    except ImportError as e:  # webapp.py yo'q bo'lsa ham bot ishlayveradi
        create_app = None
        log.warning("Mini App o'chirilgan (%s). webapp.py va miniapp.html ni bot.py yoniga qo'ying.", e)

    dp = Dispatcher()
    dp.include_router(router)
    ctx = {
        "db": db,
        "token": BOT_TOKEN,
        "admins": ADMIN_IDS,
        "get_balance": get_balance,
        "add_credits": add_credits,
        "make_invoice": make_invoice,
        "get_bot": lambda: _bot,
        "uzs_enabled": bool(PAYMENT_PROVIDER_TOKEN),
        "items": [
            {"id": k, "label": v[0], "stars": v[1], "uzs": UZS_PRICES[k], "sub": k == "sub30"}
            for k, v in ITEMS.items()
        ],
    }
    if create_app:
        runner = web.AppRunner(create_app(ctx))
        await runner.setup()
        await web.TCPSite(runner, "0.0.0.0", PORT).start()
        log.info("Mini App serveri: http://localhost:%s/app", PORT)
        global _keepalive_task
        _keepalive_task = asyncio.create_task(keep_alive())
    first = True
    while True:
        bot = Bot(BOT_TOKEN, session=AiohttpSession(timeout=180))
        _bot = bot
        try:
            if first:
                await setup_profile(bot)
                first = False
            await bot.delete_webhook(drop_pending_updates=True)
            await dp.start_polling(bot)
            break
        except Exception as e:  # noqa: BLE001
            log.warning("Ulanish xatosi: %s. 5 soniyadan keyin qayta uriniladi", e)
            await asyncio.sleep(5)
        finally:
            await bot.session.close()


if __name__ == "__main__":
    asyncio.run(main())
