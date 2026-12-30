import os
import sys
import re
import json
import time
import socket
import urllib.parse
import threading
from concurrent.futures import ThreadPoolExecutor, as_completed

if sys.platform.startswith('win'):
    try:
        sys.stdout.reconfigure(encoding='utf-8')
        sys.stderr.reconfigure(encoding='utf-8')
    except Exception:
        pass

import requests
import telebot
from telebot import types
from flask import Flask
from dotenv import load_dotenv

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
load_dotenv(os.path.join(BASE_DIR, '.env'))

BOT_TOKEN = os.environ.get(
    "TELEGRAM_BOT_TOKEN",
    os.environ.get("BOT_TOKEN", "9228381418:AAFW_fOI4dnZl0HVnL3JfMWo4nkcbpvP1WQ")
).strip()

bot = telebot.TeleBot(BOT_TOKEN, parse_mode="HTML")

SUBSCRIBERS_FILE = os.path.join(BASE_DIR, "subscribers.json")
_SUB_LOCK = threading.Lock()
_PROXY_CACHE_LOCK = threading.Lock()
_PROXY_CACHE = {"ts": 0.0, "items": []}

PROXY_SOURCES = [
    "https://mtpro.xyz/api/?type=mtproto",
    "https://raw.githubusercontent.com/hookzof/socks5_list/master/tg/mtproto.json",
    "https://raw.githubusercontent.com/ALIILAPRO/MTProtoProxy/main/mtproto.txt",
    "https://raw.githubusercontent.com/Sorin-P/MTProto-Proxy-List/main/proxies.json",
]

COUNTRY_FLAGS = {
    "DE": "🇩🇪", "NL": "🇳🇱", "US": "🇺🇸", "FR": "🇫🇷", "GB": "🇬🇧",
    "UK": "🇬🇧", "FI": "🇫🇮", "PL": "🇵🇱", "RU": "🇷🇺", "SG": "🇸🇬",
    "TR": "🇹🇷", "AE": "🇦🇪", "CA": "🇨🇦", "SE": "🇸🇪", "CH": "🇨🇭",
    "IT": "🇮🇹", "ES": "🇪🇸", "JP": "🇯🇵", "IN": "🇮🇳", "IR": "🇮🇷",
}


def _load_subscribers() -> set:
    with _SUB_LOCK:
        if not os.path.exists(SUBSCRIBERS_FILE):
            return set()
        try:
            with open(SUBSCRIBERS_FILE, "r", encoding="utf-8") as f:
                data = json.load(f)
            return {int(x) for x in data if str(x).lstrip("-").isdigit()}
        except Exception:
            return set()


def _save_subscribers(subs: set) -> None:
    with _SUB_LOCK:
        try:
            with open(SUBSCRIBERS_FILE, "w", encoding="utf-8") as f:
                json.dump(sorted(subs), f)
        except Exception:
            pass


def _parse_proxy_entries(raw_text: str) -> list:
    found = []
    txt = (raw_text or "").strip()
    if not txt:
        return found

    # 1. محاولة التحليل كـ JSON
    if txt.startswith("[") or txt.startswith("{"):
        try:
            parsed = json.loads(txt)
            items = parsed if isinstance(parsed, list) else (parsed.get("proxies") or parsed.get("data") or [])
            if isinstance(items, list):
                for item in items:
                    if not isinstance(item, dict):
                        continue
                    host = str(item.get("host") or item.get("ip") or item.get("server") or "").strip()
                    port_raw = item.get("port")
                    secret = str(item.get("secret") or "").strip()
                    country = str(item.get("country") or item.get("country_code") or "").strip().upper()
                    if host and port_raw and secret:
                        try:
                            port = int(port_raw)
                            if 1 <= port <= 65535:
                                found.append({
                                    "host": host,
                                    "port": port,
                                    "secret": secret,
                                    "country": country,
                                })
                        except Exception:
                            pass
        except Exception:
            pass

    # 2. استخراج روابط t.me/proxy أو tg://proxy من النص
    for m in re.finditer(r'(?:https?://t\.me/proxy\?|tg://proxy\?)([^\s"\'<>]+)', txt):
        qs = urllib.parse.parse_qs(m.group(1))
        host = (qs.get("server") or [""])[0].strip()
        port_s = (qs.get("port") or [""])[0].strip()
        secret = (qs.get("secret") or [""])[0].strip()
        if host and port_s.isdigit() and secret:
            port = int(port_s)
            if 1 <= port <= 65535:
                found.append({"host": host, "port": port, "secret": secret, "country": ""})

    return found


def _test_tcp_ping(proxy: dict, timeout: float = 2.2):
    host = proxy["host"]
    port = proxy["port"]
    t0 = time.perf_counter()
    try:
        with socket.create_connection((host, port), timeout=timeout):
            ms = int(round((time.perf_counter() - t0) * 1000))
            res = dict(proxy)
            res["ping_ms"] = ms
            return res
    except Exception:
        return None


def _test_proxy_stability(proxy: dict, rounds: int = 3, timeout: float = 2.0):
    """فحص البروكسي عدة مرات لحساب نسبة الثبات ومتوسط السرعة بدقة."""
    host = proxy["host"]
    port = proxy["port"]
    pings = []
    for r_idx in range(rounds):
        t0 = time.perf_counter()
        try:
            with socket.create_connection((host, port), timeout=timeout):
                pings.append(int(round((time.perf_counter() - t0) * 1000)))
        except Exception:
            pass
        if r_idx < rounds - 1:
            time.sleep(0.12)
    if not pings:
        return None
    res = dict(proxy)
    res["ping_ms"] = int(round(sum(pings) / len(pings)))
    res["stability"] = int(round((len(pings) / rounds) * 100))
    res["hits"] = len(pings)
    return res


def get_working_proxies(force_refresh: bool = False, limit: int = 5) -> list:
    now = time.time()
    with _PROXY_CACHE_LOCK:
        if not force_refresh and _PROXY_CACHE["items"] and (now - _PROXY_CACHE["ts"]) < 300:
            return _PROXY_CACHE["items"][:limit]

    candidates = []
    seen_keys = set()
    headers = {"User-Agent": "Mozilla/5.0"}

    for src_url in PROXY_SOURCES:
        try:
            r = requests.get(src_url, headers=headers, timeout=10)
            if r.status_code == 200:
                for p in _parse_proxy_entries(r.text):
                    key = (p["host"], p["port"])
                    if key not in seen_keys:
                        seen_keys.add(key)
                        candidates.append(p)
        except Exception as e:
            print(f"[WARN] Source failed {src_url}: {e}")

    # المرحلة 1: فحص سريع بالتوازي لـ 80 مرشحاً
    quick_live = []
    if candidates:
        with ThreadPoolExecutor(max_workers=25) as pool:
            futs = [pool.submit(_test_tcp_ping, p) for p in candidates[:80]]
            for fut in as_completed(futs):
                res = fut.result()
                if res is not None:
                    quick_live.append(res)

    quick_live.sort(key=lambda x: x["ping_ms"])

    # المرحلة 2: اختبار الثبات (3 جولات) لأفضل 15 بروكسي لاختيار الأقوى والأثبت
    verified = []
    if quick_live:
        with ThreadPoolExecutor(max_workers=15) as pool:
            futs = [pool.submit(_test_proxy_stability, p, 3, 2.0) for p in quick_live[:15]]
            for fut in as_completed(futs):
                res = fut.result()
                if res is not None:
                    verified.append(res)

    verified.sort(key=lambda x: (-x.get("hits", 0), x["ping_ms"]))
    with _PROXY_CACHE_LOCK:
        _PROXY_CACHE["ts"] = time.time()
        _PROXY_CACHE["items"] = verified

    return verified[:limit]


def build_proxy_url(p: dict) -> str:
    params = urllib.parse.urlencode({
        "server": p["host"],
        "port": str(p["port"]),
        "secret": p["secret"],
    })
    return f"https://t.me/proxy?{params}"


def build_proxies_message_and_markup(proxies: list, chat_id: int):
    subs = _load_subscribers()
    is_sub = chat_id in subs

    if not proxies:
        text = (
            "⚠️ <b>تعذر العثور على بروكسيات شغالة في هذه اللحظة.</b>\n"
            "يرجى المحاولة مرة أخرى بعد قليل بالضغط على زر التحديث."
        )
    else:
        lines = [
            "🏆 <b>أقوى وأسرع بروكسيات MTProto اليوم:</b>",
            "<i>تم اختيارها بعد اختبار الثبات (3 جولات) — اضغط للاتصال فوراً بدون VPN:</i>\n",
        ]
        for idx, p in enumerate(proxies, 1):
            cc = p.get("country") or ""
            flag = COUNTRY_FLAGS.get(cc, "🌐")
            cc_lbl = f" ({cc})" if cc else ""
            stab = p.get("stability", 100)
            crown = "🏆 <b>[الأقوى]</b> " if idx == 1 else f"{idx}. "
            lines.append(f"{crown}{flag} <code>{p['host']}:{p['port']}</code>{cc_lbl} — <b>{p['ping_ms']} ms</b> (ثبات {stab}%)")
        lines.append("\n💡 <i>نصيحة: أضف البروكسي الأول و2 احتياط في إعدادات تليجرام.</i>")
        text = "\n".join(lines)

    markup = types.InlineKeyboardMarkup(row_width=1)
    for idx, p in enumerate(proxies, 1):
        cc = p.get("country") or ""
        flag = COUNTRY_FLAGS.get(cc, "🌐")
        lbl = f"🏆 اتصال بالأقوى {flag} ({p['ping_ms']} ms)" if idx == 1 else f"🔗 احتياط {idx} {flag} ({p['ping_ms']} ms)"
        markup.add(
            types.InlineKeyboardButton(
                lbl,
                url=build_proxy_url(p)
            )
        )

    sub_label = "🔕 إيقاف التحديث اليومي" if is_sub else "🔔 تفعيل التحديث اليومي (9 صباحاً)"
    markup.row(
        types.InlineKeyboardButton("🔄 تحديث وفحص الآن", callback_data="px_refresh"),
        types.InlineKeyboardButton(sub_label, callback_data="px_toggle_sub"),
    )
    return text, markup


@bot.message_handler(commands=["start", "help", "proxy"])
def handle_start(message):
    chat_id = message.chat.id
    wait_msg = bot.reply_to(message, "⏳ <b>جاري فحص وجلب أسرع بروكسيات MTProto الشغالة الآن...</b>")
    proxies = get_working_proxies(force_refresh=False, limit=6)
    text, markup = build_proxies_message_and_markup(proxies, chat_id)
    try:
        bot.edit_message_text(text, chat_id=chat_id, message_id=wait_msg.message_id, reply_markup=markup)
    except Exception:
        bot.send_message(chat_id, text, reply_markup=markup)


@bot.callback_query_handler(func=lambda call: call.data == "px_refresh")
def handle_refresh(call):
    chat_id = call.message.chat.id
    bot.answer_callback_query(call.id, "⏳ جاري فحص البروكسيات...")
    try:
        bot.edit_message_text("⏳ <b>جاري فحص البروكسيات من جديد، انتظر ثوانٍ...</b>", chat_id=chat_id, message_id=call.message.message_id)
    except Exception:
        pass
    proxies = get_working_proxies(force_refresh=True, limit=6)
    text, markup = build_proxies_message_and_markup(proxies, chat_id)
    try:
        bot.edit_message_text(text, chat_id=chat_id, message_id=call.message.message_id, reply_markup=markup)
    except Exception:
        bot.send_message(chat_id, text, reply_markup=markup)


@bot.callback_query_handler(func=lambda call: call.data == "px_toggle_sub")
def handle_toggle_sub(call):
    chat_id = call.message.chat.id
    subs = _load_subscribers()
    if chat_id in subs:
        subs.remove(chat_id)
        note = "🔕 تم إيقاف التحديث اليومي."
    else:
        subs.add(chat_id)
        note = "🔔 تم تفعيل التحديث اليومي (9:00 صباحاً بتوقيت العراق)!"
    _save_subscribers(subs)
    bot.answer_callback_query(call.id, note, show_alert=False)
    proxies = get_working_proxies(force_refresh=False, limit=6)
    text, markup = build_proxies_message_and_markup(proxies, chat_id)
    try:
        bot.edit_message_reply_markup(chat_id=chat_id, message_id=call.message.message_id, reply_markup=markup)
    except Exception:
        pass


@bot.message_handler(func=lambda m: True)
def handle_any_text(message):
    handle_start(message)


def auto_broadcast_loop():
    """تحديث يومي تلقائي الساعة 9:00 صباحاً بتوقيت العراق (UTC+3) مع تثبيت أقوى بروكسي."""
    last_sent_day = None
    while True:
        try:
            # توقيت العراق (UTC+3)
            iq_now = time.gmtime(time.time() + 3 * 3600)
            day_key = (iq_now.tm_year, iq_now.tm_yday)
            if iq_now.tm_hour >= 9 and last_sent_day != day_key:
                subs = _load_subscribers()
                if subs:
                    proxies = get_working_proxies(force_refresh=True, limit=5)
                    if proxies:
                        for cid in list(subs):
                            try:
                                text, markup = build_proxies_message_and_markup(proxies, cid)
                                sent = bot.send_message(cid, "📅 <b>التحديث اليومي التلقائي — أقوى بروكسي لليوم:</b>\n\n" + text, reply_markup=markup)
                                try:
                                    bot.pin_chat_message(cid, sent.message_id, disable_notification=True)
                                except Exception:
                                    pass
                            except Exception as e:
                                print(f"[WARN] Daily broadcast failed for {cid}: {e}")
                last_sent_day = day_key
        except Exception as e:
            print(f"[WARN] auto_broadcast_loop error: {e}")
        time.sleep(60)


def keep_awake():
    """منع خمول السيرفر السحابي المجاني على Render لضمان عمل المؤقت اليومي 24/7."""
    url = os.environ.get("RENDER_EXTERNAL_URL", "").strip()
    while True:
        if url:
            try:
                requests.get(url, timeout=10)
            except Exception:
                pass
        time.sleep(14 * 60)


app = Flask(__name__)


@app.route("/")
def home():
    return "<b>🤖 Auto MTProto Proxy Bot is Running 24/7! 🟢</b>", 200


def run_bot_polling():
    while True:
        try:
            print("[INFO] Auto MTProto Proxy Bot polling started...")
            bot.infinity_polling(timeout=60, long_polling_timeout=60, skip_pending=True)
        except Exception as e:
            print(f"[ERROR] Polling restarted: {e}")
            time.sleep(5)


threading.Thread(target=run_bot_polling, daemon=True).start()
threading.Thread(target=auto_broadcast_loop, daemon=True).start()
threading.Thread(target=keep_awake, daemon=True).start()

if __name__ == "__main__":
    port = int(os.environ.get("PORT", 8090))
    app.run(host="0.0.0.0", port=port)
