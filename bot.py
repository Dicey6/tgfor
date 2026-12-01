"""
Elyfund Telegram bot
--------------------
Button-driven trading console (home screen, positions, open trade, close, account, history, alerts) on top of the
Elyfund Supabase project. Writes go through service-role-only wrappers (public.bot_*), executed by the bot-executor
edge function with the same rules as the website. Runs long-polling + a tiny HTTP server so Render's free tier can be
kept awake by an uptime pinger.
"""
from __future__ import annotations

import asyncio
import html
import logging
import os
import re
import sys
import time
from collections import defaultdict
from contextlib import suppress
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Any, Optional, Union

import httpx
from aiogram import Bot, Dispatcher, F, Router
from aiogram.client.default import DefaultBotProperties
from aiogram.enums import ParseMode
from aiogram.exceptions import TelegramAPIError, TelegramBadRequest, TelegramForbiddenError, TelegramRetryAfter
from aiogram.filters import Command, CommandObject, CommandStart
from aiogram.types import (
    BotCommand,
    CallbackQuery,
    ErrorEvent,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    Message,
)
from aiohttp import web

# --------------------------------------------------------------------------- config


def need(name: str) -> str:
    v = os.getenv(name, "").strip()
    if not v:
        sys.exit(f"Missing required environment variable: {name}")
    return v


TOKEN = need("TELEGRAM_BOT_TOKEN")
SUPABASE_URL = need("SUPABASE_URL").rstrip("/")
SERVICE_KEY = need("SUPABASE_SERVICE_ROLE_KEY")
ADMINS = {int(x) for x in re.split(r"[,\s]+", os.getenv("ADMIN_CHAT_IDS", "")) if x.strip().lstrip("-").isdigit()}
POLL_SECONDS = max(5, int(os.getenv("POLL_SECONDS", "8")))
BRAND = os.getenv("BRAND_NAME", "Elyfund")
DASHBOARD = os.getenv("DASHBOARD_URL", "https://elyfund.online")
PORT = int(os.getenv("PORT", "10000"))
WARN_AT = float(os.getenv("RISK_WARN_PCT", "80")) / 100

ACTIVE = ("phase1", "phase2", "funded")
MAJORS = ("BTC", "ETH", "SOL", "HYPE")
LEVERAGES = (1, 2, 3, 5, 10, 15, 20, 25, 40, 50)

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
logging.getLogger("httpx").setLevel(logging.WARNING)
log = logging.getLogger("elyfund-bot")

# --------------------------------------------------------------------------- database


class DBError(Exception):
    pass


class DB:
    """Minimal PostgREST client (service role)."""

    def __init__(self) -> None:
        self.http = httpx.AsyncClient(
            base_url=f"{SUPABASE_URL}/rest/v1",
            headers={"apikey": SERVICE_KEY, "Authorization": f"Bearer {SERVICE_KEY}"},
            timeout=15,
        )

    async def _req(self, method: str, path: str, **kw: Any) -> httpx.Response:
        try:
            r = await self.http.request(method, path, **kw)
        except httpx.HTTPError as e:
            raise DBError(f"network error: {e!r}") from e
        if r.status_code >= 400:
            raise DBError(f"{r.status_code} {r.text[:300]}")
        return r

    async def select(self, table: str, params: dict[str, str]) -> list[dict]:
        return (await self._req("GET", f"/{table}", params=params)).json()

    async def count(self, table: str, params: Optional[dict[str, str]] = None) -> int:
        r = await self._req("HEAD", f"/{table}", params=params or {}, headers={"Prefer": "count=exact"})
        return int(r.headers.get("content-range", "*/0").split("/")[-1])

    async def patch(self, table: str, params: dict[str, str], body: dict) -> None:
        await self._req("PATCH", f"/{table}", params=params, json=body)

    async def rpc(self, fn: str, args: dict) -> Any:
        """Calls public.bot_<fn>, a service-role-only wrapper around bot.<fn>."""
        return (await self._req("POST", f"/rpc/bot_{fn}", json=args)).json()


class Prices:
    """Hyperliquid mid prices (same feed the website and executor use)."""

    def __init__(self) -> None:
        self.http = httpx.AsyncClient(timeout=8)
        self.mids: dict[str, float] = {}
        self.at = 0.0

    async def get(self, max_age: float = 3.0) -> dict[str, float]:
        age = time.monotonic() - self.at
        if self.mids and age < max_age:
            return self.mids
        try:
            r = await self.http.post("https://api.hyperliquid.xyz/info", json={"type": "allMids"})
            r.raise_for_status()
            fresh: dict[str, float] = {}
            for k, v in r.json().items():
                if k.startswith("@"):
                    continue
                with suppress(TypeError, ValueError):
                    fresh[k] = float(v)
            if fresh:
                self.mids, self.at = fresh, time.monotonic()
        except Exception as e:  # noqa: BLE001
            log.warning("price feed error: %r", e)
        return self.mids if time.monotonic() - self.at < 60 else {}  # never serve prices older than a minute


db = DB()
prices = Prices()
bot = Bot(token=TOKEN, default=DefaultBotProperties(parse_mode=ParseMode.HTML, link_preview_is_disabled=True))
router = Router()
router.message.filter(F.chat.type == "private")  # chat_id is the auth key -> private chats only
router.callback_query.filter(F.message.chat.type == "private")

# --------------------------------------------------------------------------- formatting


def esc(x: Any) -> str:
    return html.escape(str(x))


def usd(x: Any, sign: bool = False) -> str:
    x = float(x)
    body = f"${abs(x):,.2f}"
    if sign:
        return ("+" if x >= 0 else "-") + body
    return ("-" if x < 0 else "") + body


def price(x: Any) -> str:
    x = float(x)
    if x >= 1000:
        return f"{x:,.2f}"
    if x >= 1:
        return f"{x:,.3f}"
    return f"{x:.6f}"


def eth(x: Any) -> str:
    return f"{float(x):.6f}".rstrip("0").rstrip(".") + " ETH"


def short(addr: Any) -> str:
    a = str(addr or "")
    return f"{a[:6]}…{a[-4:]}" if len(a) > 12 else a


def dot(x: float) -> str:
    return "🟢" if x >= 0 else "🔴"


def sq(x: float) -> str:
    """Green/red square for profit/loss."""
    return "🟩" if x >= 0 else "🟥"


def bar(frac: float, n: int = 10) -> str:
    """Progress toward a goal: green boxes."""
    k = round(max(0.0, min(1.0, frac)) * n)
    return "🟩" * k + "⬜" * (n - k)


def risk_bar(used: float, n: int = 10) -> str:
    """How much of a loss limit is used: green while safe, yellow when getting close, red near the limit."""
    k = round(max(0.0, min(1.0, used)) * n)
    color = "🟩" if used < 0.5 else ("🟨" if used < WARN_AT else "🟥")
    return color * k + "⬜" * (n - k)


def pnl_bar(roi: float, n: int = 10) -> str:
    """ROI on margin as boxes: each box is 10%; green when in profit, red when in loss."""
    k = min(n, round(abs(roi) / 10))
    if k == 0 and abs(roi) >= 0.5:
        k = 1
    return sq(roi) * k + "⬜" * (n - k)


def split_bar(long_usd: float, short_usd: float, n: int = 10) -> str:
    total = long_usd + short_usd
    if total <= 0:
        return "⬜" * n
    kl = round(n * long_usd / total)
    return "🟩" * kl + "🟥" * (n - kl)


def age(ts: Any) -> str:
    dt = parse_ts(ts)
    if not dt:
        return "—"
    secs = max(0, int((now_utc() - dt).total_seconds()))
    d, rem = divmod(secs, 86400)
    h, rem = divmod(rem, 3600)
    return f"{d}d {h}h" if d else (f"{h}h {rem // 60}m" if h else f"{rem // 60}m")


def now_utc() -> datetime:
    return datetime.now(timezone.utc)


def iso(dt: datetime) -> str:
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


def parse_ts(s: Any) -> Optional[datetime]:
    try:
        return datetime.fromisoformat(str(s).replace("Z", "+00:00"))
    except ValueError:
        return None


def left(dt: Optional[datetime]) -> str:
    if not dt:
        return "—"
    secs = int((dt - now_utc()).total_seconds())
    if secs <= 0:
        return "ended"
    d, rem = divmod(secs, 86400)
    h, rem = divmod(rem, 3600)
    return f"{d}d {h}h" if d else f"{h}h {rem // 60}m"


def upnl(p: dict, mark: float) -> float:
    """Same formula as the website / executor."""
    return (mark - float(p["entry_price"])) * float(p["qty"]) * (1 if p["side"] == "long" else -1)


def pos_block(p: dict, mark: Optional[float], full: bool = False) -> str:
    """Position card with a green/red ROI meter. `full` adds TP/SL scenarios, age and notional detail."""
    long = p["side"] == "long"
    side = "LONG" if long else "SHORT"
    entry, size, lev = float(p["entry_price"]), float(p["size_usd"]), p["leverage"]
    margin = float(p.get("margin") or 0)
    if mark is None:
        return f"⚪ <b>{esc(p['market'])}</b> {side} ×{lev}\n   Entry {price(entry)} · mark unavailable · size {usd(size)}"
    pl = upnl(p, mark)
    roi = pl / margin * 100 if margin else 0.0
    move = (mark / entry - 1) * 100 if entry else 0.0
    lines = [
        f"{sq(pl)} <b>{esc(p['market'])}</b> {'📈' if long else '📉'} {side} ×{lev}",
        f"{pnl_bar(roi)}  <b>{roi:+.1f}%</b>",
        f"PnL <b>{usd(pl, True)}</b> · size {usd(size)} · margin {usd(margin)}",
        f"Entry {price(entry)} → mark <b>{price(mark)}</b> ({move:+.2f}%)",
    ]
    for key, icon, name in (("tp_price", "🎯", "TP"), ("sl_price", "🛑", "SL")):
        lvl = p.get(key)
        if lvl is None:
            if full:
                lines.append(f"{icon} {name}: not set")
            continue
        lvl = float(lvl)
        away = (lvl / mark - 1) * 100 if mark else 0.0
        extra = f" → <b>{usd(upnl(p, lvl), True)}</b> if hit" if full else ""
        lines.append(f"{icon} {name} {price(lvl)} ({abs(away):.2f}% away){extra}")
    if full:
        lines.append(f"⏱ Open for {age(p.get('opened_at'))}")
    return "\n".join(lines)


def tpsl_price(side: str, kind: str, mark: float, pct: float) -> float:
    """Price `pct`% away from the mark, in the profitable direction for TP ('t') and the losing one for SL ('s')."""
    up = (side == "long") == (kind == "t")
    return float(f"{mark * (1 + pct / 100 if up else 1 - pct / 100):.6g}")


def is_eval(ch: dict, plan: dict) -> bool:
    return plan.get("win_rate_required_pct") is not None and ch.get("phase") == 1


def label(ch: dict, plan: dict) -> str:
    st = ch["status"]
    if st == "pending_payment":
        return "Awaiting payment"
    if st == "failed":
        return "Failed"
    if st == "funded":
        return "Funded"
    if is_eval(ch, plan):
        return "Evaluation"
    return "Phase 2" if st == "phase2" else "Phase 1"


def plan_title(plan: dict) -> str:
    name = f"{plan['name']} · " if plan.get("name") else ""
    return f"{name}{usd(plan['size_usd'])}"


def stats_of(hist: list[dict], ch: dict, plan: dict) -> dict:
    """Mirror of the website's statsOf: wins = closed trades with profit; liquidations count as losses."""
    wins = sum(1 for p in hist if p["status"] == "closed" and float(p.get("realized_pnl") or 0) > 0)
    days = len({str(p.get("closed_at"))[:10] for p in hist})
    ends = None
    if plan.get("eval_days"):
        start = parse_ts(ch.get("started_at") or ch.get("created_at"))
        ends = start + timedelta(days=float(plan["eval_days"])) if start else None
    n = len(hist)
    return {"trades": n, "wins": wins, "win_rate": wins / n * 100 if n else 0.0, "days": days, "ends": ends}


def metrics(ch: dict, plan: dict, pos: list[dict], mids: dict[str, float]) -> dict:
    """Mirrors the website's risk rules (static drawdown from start; daily loss only if the plan has one)."""
    start, bal = float(ch["starting_balance"]), float(ch["balance"])
    open_pnl, stale = 0.0, False
    for p in pos:
        m = mids.get(p["market"])
        if m is None:
            stale = True
        else:
            open_pnl += upnl(p, m)
    equity = bal + open_pnl
    today = now_utc().date().isoformat()
    day_start = float(ch["day_start_equity"]) if ch.get("day_started_on") == today else equity
    dd_lim = start * float(plan["max_drawdown_pct"]) / 100
    has_daily = plan.get("max_daily_loss_pct") is not None
    dl_lim = start * float(plan["max_daily_loss_pct"]) / 100 if has_daily else 0.0
    dd_loss, dl_loss = max(0.0, start - equity), max(0.0, day_start - equity)
    return {
        "equity": equity,
        "upnl": open_pnl,
        "stale": stale,
        "has_daily": has_daily,
        "dd_used": dd_loss / dd_lim if dd_lim else 0.0,
        "dl_used": dl_loss / dl_lim if dl_lim else 0.0,
        "dd_pct": dd_loss / start * 100 if start else 0.0,
        "dl_pct": dl_loss / start * 100 if start else 0.0,
    }


def account_block(ch: dict, plan: dict, pos: list[dict], mids: dict[str, float], stats: Optional[dict]) -> str:
    st = ch["status"]
    head = f"<b>{esc(plan_title(plan))} — {label(ch, plan)}</b>"
    if st == "pending_payment":
        return head + "\n⏳ Waiting for payment confirmation. Your challenge starts as soon as it's confirmed."
    if st == "failed":
        return head + f"\n❌ {esc(ch.get('fail_reason') or 'Rules breached')}\nStart a new challenge on the dashboard to try again."
    m = metrics(ch, plan, pos, mids)
    used = sum(float(p["margin"]) for p in pos)
    start = float(ch["starting_balance"])
    lines = [
        head,
        "",
        f"💰 Equity <b>{usd(m['equity'])}</b> ({usd(m['equity'] - start, True)} vs start)",
        f"🏦 Balance {usd(ch['balance'])} · open PnL {sq(m['upnl'])} {usd(m['upnl'], True)}",
        f"🧮 Margin used {usd(used)} · available <b>{usd(max(0.0, m['equity'] - used))}</b>",
        "",
    ]
    if is_eval(ch, plan) and stats is not None:
        req = float(plan["win_rate_required_pct"])
        mind = int(plan.get("min_trading_days") or 0)
        lines.append("<b>🎯 Evaluation — what you need to pass</b>")
        lines.append(f"Win rate  {bar(stats['win_rate'] / req if req else 0)}  <b>{stats['win_rate']:.0f}%</b> / {req:g}% needed")
        lines.append(f"   {stats['wins']} winning of {stats['trades']} closed trades (liquidations count as losses)")
        if mind:
            lines.append(f"Trading days  {bar(stats['days'] / mind)}  <b>{stats['days']}</b> / {mind}")
            lines.append("   days on which you closed at least one trade")
        if stats["ends"]:
            lines.append(f"⏳ Time left <b>{left(stats['ends'])}</b>")
        lines.append("<i>Pass = win rate and trading days reached, with no open positions.</i>")
        lines.append("")
    else:
        target = plan.get("phase1_target_pct") if ch["phase"] == 1 else plan.get("phase2_target_pct") if ch["phase"] == 2 else None
        if target:
            gain = (float(ch["balance"]) - start) / start * 100
            lines.append("<b>🎯 Profit target</b>")
            lines.append(f"{bar(gain / float(target))}  <b>{gain:.1f}%</b> of {float(target):g}%")
            if gain >= float(target) and pos:
                lines.append("↳ Target reached — close open positions to advance.")
            lines.append("")
    lines.append("<b>🛡 Risk limits</b> <i>(🟩 safe · 🟨 careful · 🟥 danger)</i>")
    lines.append(f"Drawdown  {risk_bar(m['dd_used'])}  <b>{m['dd_pct']:.2f}%</b> of {float(plan['max_drawdown_pct']):g}% max")
    lines.append("   measured from your starting balance — hit it and the challenge fails")
    if m["has_daily"]:
        lines.append(f"Daily loss  {risk_bar(m['dl_used'])}  <b>{m['dl_pct']:.2f}%</b> of {float(plan['max_daily_loss_pct']):g}% max")
    extra = []
    if plan.get("max_positions"):
        extra.append(f"max {plan['max_positions']} positions ({len(pos)} open)")
    if plan.get("max_leverage"):
        extra.append(f"max leverage ×{plan['max_leverage']}")
    if extra:
        lines.append("📌 " + " · ".join(extra))
    if m["stale"]:
        lines.append("<i>Some prices unavailable — open PnL is partial.</i>")
    return "\n".join(lines)


# --------------------------------------------------------------------------- telegram helpers

Target = Union[Message, CallbackQuery]


def kb(*rows: list[InlineKeyboardButton]) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(inline_keyboard=[list(r) for r in rows])


def btn(text: str, data: str) -> InlineKeyboardButton:
    return InlineKeyboardButton(text=text, callback_data=data)


def url_btn(text: str = "🌐 Dashboard") -> InlineKeyboardButton:
    return InlineKeyboardButton(text=text, url=DASHBOARD)


HOME_BTN = btn("🏠 Home", "h")


async def send(chat_id: int, text: str, **kw: Any) -> Optional[Message]:
    for _ in range(2):
        try:
            return await bot.send_message(chat_id, text, **kw)
        except TelegramRetryAfter as e:
            await asyncio.sleep(e.retry_after + 0.5)
        except TelegramForbiddenError:
            log.info("chat %s blocked the bot", chat_id)
            return None
        except TelegramAPIError as e:
            log.warning("send to %s failed: %r", chat_id, e)
            return None
    return None


async def show(target: Target, text: str, markup: Optional[InlineKeyboardMarkup] = None) -> None:
    """Edit the tapped message in place (BONKbot style); send a new message for typed commands."""
    if isinstance(target, CallbackQuery):
        try:
            await target.message.edit_text(text, reply_markup=markup)
            return
        except TelegramBadRequest as e:
            if "not modified" in str(e):
                return
        except TelegramAPIError:
            pass
        await send(target.message.chat.id, text, reply_markup=markup)
    else:
        await target.answer(text, reply_markup=markup)


async def alert_admins(text: str) -> None:
    for cid in ADMINS:
        await send(cid, text)


# --------------------------------------------------------------------------- data helpers

LINK_COLS = "user_id,chat_id,notify,can_close,can_trade,tg_username"
POS_COLS = "id,user_id,challenge_id,market,side,size_usd,leverage,margin,entry_price,exit_price,qty,realized_pnl,tp_price,sl_price,status,opened_at,closed_at"
PLAN_COLS = "challenge_plans(name,size_usd,max_daily_loss_pct,max_drawdown_pct,phase1_target_pct,phase2_target_pct,max_leverage,max_positions,win_rate_required_pct,eval_days,min_trading_days)"
CH_COLS = f"id,user_id,status,phase,starting_balance,balance,day_start_equity,day_started_on,fail_reason,started_at,created_at,{PLAN_COLS}"


async def get_link(chat_id: int) -> Optional[dict]:
    rows = await db.select("telegram_links", {"select": LINK_COLS, "chat_id": f"eq.{chat_id}"})
    return rows[0] if rows else None


async def open_positions(user_id: str) -> list[dict]:
    return await db.select(
        "positions", {"select": POS_COLS, "user_id": f"eq.{user_id}", "status": "eq.open", "order": "opened_at.desc"}
    )


_names: dict[str, str] = {}


async def username(user_id: str) -> str:
    if user_id not in _names:
        rows = await db.select("profiles", {"select": "username", "id": f"eq.{user_id}"})
        _names[user_id] = "@" + rows[0]["username"] if rows and rows[0].get("username") else user_id[:8]
    return _names[user_id]


async def snapshot(link: dict) -> dict:
    """Everything a screen needs: challenge, plan, positions, prices, equity/available, evaluation stats."""
    uid = link["user_id"]
    chs = await db.select("challenges", {"select": CH_COLS, "user_id": f"eq.{uid}", "order": "created_at.desc", "limit": "6"})
    pos = await open_positions(uid)
    mids = await prices.get()
    active = next((c for c in chs if c["status"] in ACTIVE), None)
    ch = active or (chs[0] if chs else None)
    s: dict[str, Any] = {"chs": chs, "ch": ch, "pos": pos, "mids": mids, "active": active is not None, "plan": None}
    if ch and ch.get("challenge_plans"):
        plan = ch["challenge_plans"]
        chpos = [p for p in pos if p["challenge_id"] == ch["id"]]
        m = metrics(ch, plan, chpos, mids)
        used = sum(float(p["margin"]) for p in chpos)
        s.update(plan=plan, chpos=chpos, m=m, used=used, available=max(0.0, m["equity"] - used), stats=None)
        if is_eval(ch, plan) and ch["status"] in ACTIVE:
            hist = await db.select(
                "positions",
                {"select": "status,realized_pnl,closed_at", "challenge_id": f"eq.{ch['id']}", "status": "neq.open", "limit": "500"},
            )
            s["stats"] = stats_of(hist, ch, plan)
    return s


# --------------------------------------------------------------------------- screens: home & lists

HELP = (
    f"📖 <b>{esc(BRAND)} guide</b>\n\n"
    "Everything works with buttons — you rarely need to type. Pick a topic:"
)

GUIDES = {
    "start": (
        "🚀 <b>Getting started</b>\n\n"
        "1️⃣ <b>Link</b> — generate a code on the dashboard, then send <code>/link CODE</code> here (codes last 10 minutes).\n"
        "2️⃣ <b>Trade</b> — tap ➕ <b>Open trade</b> and follow the steps: market → long/short → leverage → size → confirm.\n"
        "3️⃣ <b>Manage</b> — 📊 <b>Positions</b> shows live PnL with 🟩/🟥 meters. Tap one to set 🎯 take-profit / 🛑 stop-loss or close it.\n"
        "4️⃣ <b>Track</b> — 🏦 <b>Account</b> shows your evaluation progress and risk limits; 📜 <b>History</b> your closed trades.\n\n"
        "The menu edits itself when you tap a button. Tap 🔄 <b>Refresh</b> to reload prices."
    ),
    "trade": (
        "➕ <b>How trading works</b>\n\n"
        "<b>Market order</b> — fills immediately at the current price.\n"
        "<b>Limit order</b> — you choose a price and it waits. A long fills when the price falls to it, a short when it rises to it. "
        "See and cancel them in 🧾 Orders.\n"
        "<b>Leverage</b> — size = margin × leverage. ×10 means $100 of margin controls a $1,000 position. More leverage = bigger "
        "gains <i>and</i> losses per price move.\n"
        "<b>Size</b> — the value of the position (minimum $10).\n"
        "<b>Margin</b> — equity locked while a position is open (size ÷ leverage). Available margin = equity − margin used.\n\n"
        "🎯 <b>Take profit</b> closes a position automatically in profit; 🛑 <b>stop loss</b> closes it to cap the loss. "
        "Long: TP above the price, SL below. Short: the opposite.\n\n"
        "TP/SL, limit orders, liquidation and drawdown are checked every minute — even when you're offline."
    ),
    "rules": (
        "📏 <b>Rules &amp; evaluation</b>\n\n"
        "Your exact numbers are on 🏦 <b>Account</b>. In general:\n"
        "• <b>Win rate</b> — share of closed trades that ended in profit. Liquidations count as losses.\n"
        "• <b>Trading days</b> — days on which you closed at least one trade; a minimum is required.\n"
        "• <b>Time limit</b> — the evaluation has a deadline.\n"
        "• <b>Max drawdown</b> — if equity falls this far below your starting balance, the challenge fails and positions are closed.\n"
        "• <b>Daily loss</b> — some plans also cap the loss within a single day.\n"
        "• <b>Max positions / leverage</b> — capped per plan.\n"
        "• <b>Liquidation</b> — if equity falls to the maintenance level, positions are liquidated.\n\n"
        "<b>To pass:</b> reach the win rate and trading days with no open positions."
    ),
    "alerts": (
        "🔔 <b>Alerts</b>\n\n"
        "You get a message when:\n"
        "• 📈 a position opens, or a limit order fills\n"
        "• 🟩/🟥 a position closes — with a note if 🎯 TP or 🛑 SL was hit, or 💥 it was liquidated\n"
        "• ⚠️ drawdown or daily loss reaches 80% of the limit\n"
        "• ⏰ your evaluation has less than 24h left\n"
        "• ✅ your challenge goes live, 🏆 you get funded, or ❌ it fails\n"
        "• 💸 a payout is requested, approved or sent\n\n"
        "Turn alerts on/off in ⚙️ Settings."
    ),
    "cmds": (
        "⌨️ <b>Commands</b>\n\n"
        "/home — main menu\n/trade — open a position\n/positions — positions, TP/SL, close\n/orders — limit orders\n"
        "/account — evaluation and risk limits\n/history — closed trades\n/prices — live prices\n"
        "/closeall — close everything\n/settings — alerts and link\n/guide — this guide\n/unlink — disconnect this chat"
    ),
}

GUIDE_KB = kb(
    [btn("🚀 Start", "g:start"), btn("➕ Trading", "g:trade")],
    [btn("📏 Rules", "g:rules"), btn("🔔 Alerts", "g:alerts")],
    [btn("⌨️ Commands", "g:cmds"), HOME_BTN],
)


async def screen_guide(t: Target, topic: Optional[str] = None) -> None:
    if topic in GUIDES:
        return await show(t, GUIDES[topic], kb([btn("📖 Guide", "g"), HOME_BTN]))
    await show(t, HELP, GUIDE_KB)


def link_prompt() -> str:
    return (
        "🔗 <b>Link your account first</b>\n\n"
        f'1. Open the <a href="{esc(DASHBOARD)}">dashboard</a> and generate a link code\n'
        "2. Send it here: <code>/link CODE</code>\n\nCodes expire after 10 minutes."
    )


def home_text(s: dict, name: str) -> str:
    lines = [f"🏦 <b>{esc(BRAND)}</b> — trading console", f"Hi {esc(name)} 👋", ""]
    ch, plan = s["ch"], s["plan"]
    if not ch or not plan:
        lines.append(f'You don\'t have a challenge yet.\nPick a plan on the <a href="{esc(DASHBOARD)}">dashboard</a> to start trading.')
        lines.append("\n📖 New here? Tap <b>Guide</b> below.")
        return "\n".join(lines)
    lines.append(f"<b>{esc(plan_title(plan))}</b> — {label(ch, plan)}")
    if ch["status"] in ACTIVE:
        m = s["m"]
        n = len(s["chpos"])
        lines += [
            f"💰 Equity <b>{usd(m['equity'])}</b> · balance {usd(ch['balance'])}",
            f"🧮 Available margin <b>{usd(s['available'])}</b> · used {usd(s['used'])}",
            f"📊 Open PnL {sq(m['upnl'])} <b>{usd(m['upnl'], True)}</b> · {n} open position{'s' if n != 1 else ''}",
        ]
        st = s.get("stats")
        if st is not None:
            req = float(plan["win_rate_required_pct"])
            mind = int(plan.get("min_trading_days") or 0)
            lines += [
                "",
                "🎯 <b>Evaluation</b>",
                f"Win rate  {bar(st['win_rate'] / req if req else 0)}  {st['win_rate']:.0f}% / {req:g}%",
                f"Trades {st['trades']} · wins {st['wins']} · days {st['days']}/{mind} · ⏳ {left(st['ends'])} left",
            ]
        lines += ["", f"🛡 Drawdown {risk_bar(m['dd_used'])} {m['dd_pct']:.1f}% of {float(plan['max_drawdown_pct']):g}%"]
        if m["stale"]:
            lines.append("<i>Prices unavailable — PnL is partial.</i>")
        tip = (
            "💡 Tap <b>Open trade</b> to place your first order."
            if n == 0
            else "💡 Tap <b>Positions</b> to set 🎯 take-profit / 🛑 stop-loss or close."
        )
        lines += ["", tip]
    elif ch["status"] == "failed":
        lines.append(f"❌ {esc(ch.get('fail_reason') or 'Rules breached')}")
    lines.append(f"<i>Updated {now_utc().strftime('%H:%M:%S')} UTC — tap 🔄 Refresh for live prices.</i>")
    return "\n".join(lines)


HOME_KB = kb(
    [btn("➕ Open trade", "o")],
    [btn("📊 Positions", "p"), btn("🧾 Orders", "or")],
    [btn("🏦 Account", "a"), btn("📜 History", "hi")],
    [btn("💹 Prices", "pr"), btn("❌ Close all", "ca")],
    [btn("📖 Guide", "g"), btn("⚙️ Settings", "s")],
    [url_btn(), btn("🔄 Refresh", "h")],
)


async def screen_home(t: Target, link: dict) -> None:
    s = await snapshot(link)
    name = link.get("tg_username") or (t.from_user.first_name if t.from_user else "trader")
    await show(t, home_text(s, name), HOME_KB)


async def screen_positions(t: Target, link: dict) -> None:
    s = await snapshot(link)
    pos, mids = s["pos"], s["mids"]
    if not pos:
        return await show(
            t,
            "📊 <b>Positions</b>\n\nYou have no open positions.\n\n"
            "💡 Tap <b>Open trade</b> to place a market or limit order. Once it's open it appears here with a live 🟩/🟥 PnL meter, "
            "and you can set 🎯 take-profit / 🛑 stop-loss or close it.",
            kb([btn("➕ Open trade", "o")], [HOME_BTN, btn("🔄 Refresh", "p")]),
        )
    total = sum(upnl(p, mids[p["market"]]) for p in pos if p["market"] in mids)
    longs = sum(float(p["size_usd"]) for p in pos if p["side"] == "long")
    shorts = sum(float(p["size_usd"]) for p in pos if p["side"] == "short")
    used = sum(float(p["margin"]) for p in pos)
    shown = pos[:6]
    head = [
        f"📊 <b>Open positions ({len(pos)})</b>",
        f"{sq(total)} Total PnL <b>{usd(total, True)}</b> · margin used {usd(used)}",
        f"{split_bar(longs, shorts)}  🟩 long {usd(longs)} · 🟥 short {usd(shorts)}",
    ]
    text = "\n".join(head) + "\n\n" + "\n\n".join(pos_block(p, mids.get(p["market"])) for p in shown)
    if len(pos) > len(shown):
        text += f"\n\n…and {len(pos) - len(shown)} more"
    text += "\n\n<i>Meter: each 🟩/🟥 box = 10% return on margin.</i>\n👆 <i>Tap a position to set TP/SL or close it.</i>"
    rows = []
    for p in pos[:10]:
        pl = upnl(p, mids[p["market"]]) if p["market"] in mids else None
        tag = f" · {usd(pl, True)}" if pl is not None else ""
        icon = sq(pl) if pl is not None else "⚪"
        rows.append([btn(f"{icon} {p['market']} {p['side'].upper()} ×{p['leverage']}{tag}", f"pd:{p['id']}")])
    rows.append([btn("❌ Close all", "ca"), btn("🔄 Refresh", "p")])
    rows.append([btn("➕ Open trade", "o"), HOME_BTN])
    await show(t, text, kb(*rows))


async def screen_position(t: Target, link: dict, pid: str) -> None:
    rows = await db.select("positions", {"select": POS_COLS, "id": f"eq.{pid}", "user_id": f"eq.{link['user_id']}"})
    if not rows or rows[0]["status"] != "open":
        return await show(t, "That position is no longer open.", kb([btn("📊 Positions", "p"), HOME_BTN]))
    mids = await prices.get()
    p = rows[0]
    note = (
        "\n\n<i>🎯 TP closes it in profit, 🛑 SL caps the loss. "
        + ("Long: TP above, SL below the price." if p["side"] == "long" else "Short: TP below, SL above the price.")
        + "</i>"
    )
    await show(
        t,
        "<b>Position</b>\n\n" + pos_block(p, mids.get(p["market"]), full=True) + note,
        kb(
            [btn("🎯 Take profit", f"tp:t:{pid}"), btn("🛑 Stop loss", f"tp:s:{pid}")],
            [btn("❌ Close position", f"c:{pid}")],
            [btn("🔄 Refresh", f"pd:{pid}"), btn("⬅ Positions", "p")],
        ),
    )


async def screen_account(t: Target, link: dict) -> None:
    s = await snapshot(link)
    if not s["chs"]:
        return await show(t, f'🏦 <b>Account</b>\n\nNo challenges yet — pick a plan on the <a href="{esc(DASHBOARD)}">dashboard</a>.', kb([HOME_BTN]))
    ch, plan = s["ch"], s["plan"]
    text = account_block(ch, plan, s["chpos"], s["mids"], s.get("stats")) if plan and "chpos" in s else "No challenge data."
    await show(t, "🏦 <b>Account</b>\n\n" + text, kb([btn("🔄 Refresh", "a"), btn("📜 History", "hi")], [btn("📖 Rules", "g:rules"), HOME_BTN]))


async def screen_history(t: Target, link: dict) -> None:
    rows = await db.select(
        "positions",
        {"select": POS_COLS, "user_id": f"eq.{link['user_id']}", "status": "in.(closed,liquidated)", "order": "closed_at.desc", "limit": "10"},
    )
    if not rows:
        return await show(
            t,
            "📜 <b>History</b>\n\nNo closed trades yet.\n\n💡 Closed positions show up here with 🟩 for a win and 🟥 for a loss.",
            kb([btn("➕ Open trade", "o"), HOME_BTN]),
        )
    pls = [float(p.get("realized_pnl") or 0) for p in rows]
    wins = sum(1 for p, x in zip(rows, pls) if p["status"] == "closed" and x > 0)
    n = len(rows)
    streak = "".join(sq(x) for x in reversed(pls))  # oldest -> newest
    lines = []
    for p, pl in zip(rows, pls):
        tag = " 💥 liquidated" if p["status"] == "liquidated" else close_reason(p)
        day = str(p.get("closed_at") or "")[5:10]
        lines.append(
            f"{sq(pl)} <b>{esc(p['market'])}</b> {p['side'].upper()} ×{p['leverage']} · "
            f"{price(p['entry_price'])} → {price(p['exit_price'])} · <b>{usd(pl, True)}</b>{tag} <i>{day}</i>"
        )
    text = (
        f"📜 <b>History</b> — last {n} trades\n"
        f"{streak}  <i>(oldest → newest)</i>\n"
        f"🟩 {wins} wins · 🟥 {n - wins} losses · {wins / n * 100:.0f}% win rate\n"
        f"Net {sq(sum(pls))} <b>{usd(sum(pls), True)}</b> · best {usd(max(pls), True)} · worst {usd(min(pls), True)}\n\n"
        + "\n".join(lines)
    )
    await show(t, text, kb([btn("🔄 Refresh", "hi"), btn("🏦 Account", "a")], [HOME_BTN]))


async def screen_prices(t: Target) -> None:
    mids = await prices.get()
    if not mids:
        return await show(t, "Price feed unavailable right now.", kb([btn("🔄 Retry", "pr"), HOME_BTN]))
    lines = [f"<b>{k}</b>  {price(mids[k])}" for k in MAJORS if k in mids]
    text = (
        "💹 <b>Prices</b> <i>(Hyperliquid mid)</i>\n\n" + "\n".join(lines)
        + "\n\n💡 Tap a market below to start a trade on it. Other markets: Open trade → Other ticker."
    )
    rows = [[btn(f"➕ {k}", f"om:{k}") for k in MAJORS if k in mids], [btn("🔄 Refresh", "pr"), HOME_BTN]]
    await show(t, text, kb(*rows))


async def screen_settings(t: Target, link: dict) -> None:
    on = lambda b: "✅ allowed" if b else "⛔ blocked"  # noqa: E731
    text = (
        "⚙️ <b>Settings</b>\n\n"
        f"🔔 Alerts: <b>{'ON' if link['notify'] else 'OFF'}</b>\n"
        "   Position opened/closed, TP/SL hits, risk warnings, challenge and payout updates.\n\n"
        f"Opening trades from Telegram: {on(link['can_trade'])}\n"
        f"Closing positions from Telegram: {on(link['can_close'])}\n"
        "<i>These permissions are set on your account.</i>\n\n"
        "🔌 <b>Unlink</b> disconnects this chat. Generate a new code on the dashboard to reconnect."
    )
    await show(
        t,
        text,
        kb(
            [btn(f"🔔 Alerts: {'ON' if link['notify'] else 'OFF'} (tap to toggle)", "sn")],
            [btn("🔌 Unlink this chat", "ul")],
            [url_btn(), HOME_BTN],
        ),
    )


# --------------------------------------------------------------------------- screens: open trade


def open_blocker(link: dict, s: dict) -> Optional[str]:
    if not link["can_trade"]:
        return "Opening positions from Telegram is turned off for your account."
    ch, plan = s["ch"], s["plan"]
    if not s["active"] or not ch or not plan:
        return "You have no active challenge. Start one on the dashboard first."
    maxp = plan.get("max_positions")
    if maxp and len(s["chpos"]) >= int(maxp):
        return f"You already have {len(s['chpos'])}/{maxp} open positions. Close one to open another."
    if s["available"] < 1:
        return "No available margin. Close a position to free some up."
    return None


def lev_options(plan: dict) -> list[int]:
    cap = int(plan.get("max_leverage") or 1)
    opts = [x for x in LEVERAGES if x <= cap]
    if cap not in opts:
        opts.append(cap)
    return opts[-8:] if len(opts) > 8 else opts


def max_lev(plan: dict) -> int:
    return int(plan.get("max_leverage") or 1)


async def screen_markets(t: Target, link: dict) -> None:
    s = await snapshot(link)
    err = open_blocker(link, s)
    if err:
        return await show(t, f"⚠️ {esc(err)}", kb([btn("📊 Positions", "p"), HOME_BTN]))
    plan = s["plan"]
    maxp = plan.get("max_positions")
    slots = f"\n📌 Positions {len(s['chpos'])}/{maxp}" if maxp else ""
    text = (
        "➕ <b>Open a trade</b>\n\n"
        f"🧮 Available margin <b>{usd(s['available'])}</b>{slots}\n"
        f"⚙️ Max leverage ×{max_lev(plan)}\n\n"
        "<b>Step 1 of 4 — pick a market.</b>\n"
        "Next you'll choose long or short, leverage and size, then confirm.\n\n"
        "💡 Long profits when the price rises, short when it falls. Want to enter at a specific price? "
        "Pick a market, then tap <b>Set a limit price</b>."
    )
    rows = [[btn(m, f"om:{m}") for m in MAJORS], [btn("Other ticker…", "ot")], [HOME_BTN]]
    await show(t, text, kb(*rows))


def resolve_market(mids: dict[str, float], raw: str) -> Optional[str]:
    raw = raw.strip().lstrip("$").lower()
    return next((k for k in mids if k.lower() == raw), None)


def lp_s(lp: float) -> str:
    return f"{lp:.10g}" if lp and lp > 0 else "0"


def lp_of(parts: list[str], i: int) -> float:
    try:
        return float(parts[i]) if len(parts) > i else 0.0
    except ValueError:
        return 0.0


async def screen_side(t: Target, market: str, lp: float = 0.0) -> None:
    mids = await prices.get()
    px = f" · {price(mids[market])}" if market in mids else ""
    kind = f"📌 <b>Limit order</b> @ {price(lp)} — waits until the market reaches it" if lp > 0 else "⚡ <b>Market order</b> — fills right away"
    rows = [[btn("🟩 Long", f"os:{market}:L:{lp_s(lp)}"), btn("🟥 Short", f"os:{market}:S:{lp_s(lp)}")]]
    rows.append([btn("↩ Switch to market", f"om:{market}")] if lp > 0 else [btn("📌 Set a limit price…", f"ot2:{market}")])
    rows.append([btn("⬅ Markets", "o")])
    await show(
        t,
        f"<b>{esc(market)}</b>{px}\n{kind}\n\n<b>Step 2 of 4 — long or short?</b>\n"
        "📈 <b>Long</b> — you profit if the price goes up\n📉 <b>Short</b> — you profit if the price goes down",
        kb(*rows),
    )


async def screen_leverage(t: Target, link: dict, market: str, side: str, lp: float = 0.0) -> None:
    s = await snapshot(link)
    plan = s["plan"]
    opts = lev_options(plan)
    rows = [[btn(f"×{x}", f"ol:{market}:{side}:{x}:{lp_s(lp)}") for x in opts[i : i + 4]] for i in range(0, len(opts), 4)]
    rows.append([btn("⬅ Back", f"om:{market}:{lp_s(lp)}")])
    word = "LONG" if side == "L" else "SHORT"
    lim = f" · limit @ {price(lp)}" if lp > 0 else ""
    await show(
        t,
        f"{'🟩' if side == 'L' else '🟥'} <b>{word} {esc(market)}</b>{lim}\n\n<b>Step 3 of 4 — leverage</b> (max ×{max_lev(plan)})\n"
        "Leverage multiplies your position size: size = margin × leverage.\n"
        "Example at ×10: $100 margin controls $1,000, and a 1% price move changes your PnL by ±10% of that margin.\n\n"
        "⚠️ Higher leverage = bigger gains <i>and</i> losses, with less room before your drawdown limit.",
        kb(*rows),
    )


async def screen_size(t: Target, link: dict, market: str, side: str, lev: int, lp: float = 0.0) -> None:
    s = await snapshot(link)
    maxn = s["available"] * lev
    word = "LONG" if side == "L" else "SHORT"
    if maxn < 10:
        return await show(t, f"Not enough margin for the $10 minimum at ×{lev}.", kb([btn("⬅ Back", f"os:{market}:{side}:{lp_s(lp)}"), HOME_BTN]))
    opts = [(25, 25), (50, 50), (75, 75), (98, 100)]
    row = []
    for pct, shown in opts:
        sz = int(maxn * pct / 100)
        if sz >= 10:
            row.append(btn(f"{'Max' if shown == 100 else str(shown) + '%'} · ${sz:,}", f"oz:{market}:{side}:{lev}:{sz}:{lp_s(lp)}"))
    rows = [row[i : i + 2] for i in range(0, len(row), 2)]
    rows.append([btn("✏️ Custom amount", f"oc:{market}:{side}:{lev}:{lp_s(lp)}")])
    rows.append([btn("⬅ Back", f"os:{market}:{side}:{lp_s(lp)}")])
    lim = f" · limit @ {price(lp)}" if lp > 0 else ""
    await show(
        t,
        f"{'🟩' if side == 'L' else '🟥'} <b>{word} {esc(market)} ×{lev}</b>{lim}\n\n<b>Step 4 of 4 — position size</b>\n"
        f"🧮 Available margin {usd(s['available'])} → biggest position at ×{lev}: <b>{usd(maxn)}</b>\n"
        "Each button shows the position size; the margin it locks is size ÷ leverage.\n"
        f"At max size, a 1% price move ≈ ±{usd(maxn * 0.01)}.\n\n"
        "💡 Smaller sizes leave margin free for more positions and room to survive swings.",
        kb(*rows),
    )


async def screen_confirm(t: Target, market: str, side: str, lev: int, size: int, lp: float = 0.0, link: Optional[dict] = None) -> None:
    mids = await prices.get()
    word = "LONG" if side == "L" else "SHORT"
    margin = size / lev
    px = f"\nMarket now {price(mids[market])}" if market in mids else ""
    how = f"📌 <b>Limit order</b> @ {price(lp)} — fills automatically when the price is reached." if lp > 0 else "⚡ <b>Market order</b> — executes immediately."
    after = ""
    if link:
        s = await snapshot(link)
        if s.get("plan"):
            after = f"\n🧮 Available margin after: <b>{usd(max(0.0, s['available'] - margin))}</b> (was {usd(s['available'])})"
    text = (
        f"✅ <b>Confirm {'limit order' if lp > 0 else 'trade'}</b>\n\n"
        f"{'🟩' if side == 'L' else '🟥'} <b>{word} {esc(market)}</b> ×{lev}\n"
        f"Size <b>{usd(size)}</b> · margin <b>{usd(margin)}</b>{px}{after}\n"
        f"A 1% move ≈ ±{usd(size * 0.01)} ({lev}% of margin)\n\n{how}\n"
        "💡 After it opens, set 🎯 take-profit / 🛑 stop-loss from Positions."
    )
    await show(t, text, kb([btn("✅ Confirm", f"oy:{market}:{side}:{lev}:{size}:{lp_s(lp)}")], [btn("✖ Cancel", "o")]))


async def screen_tpsl(t: Target, link: dict, kind: str, pid: str) -> None:
    rows = await db.select("positions", {"select": POS_COLS, "id": f"eq.{pid}", "user_id": f"eq.{link['user_id']}", "status": "eq.open"})
    if not rows:
        return await show(t, "That position is no longer open.", kb([btn("📊 Positions", "p"), HOME_BTN]))
    p = rows[0]
    mk = (await prices.get()).get(p["market"])
    word = "Take profit" if kind == "t" else "Stop loss"
    icon = "🎯" if kind == "t" else "🛑"
    cur = p.get("tp_price" if kind == "t" else "sl_price")
    pcts = (2, 5, 10, 25) if kind == "t" else (1, 2, 5, 10)
    btns, est = [], []
    if mk:
        for pc in pcts:
            lvl = tpsl_price(p["side"], kind, mk, pc)
            btns.append(btn(f"{'+' if kind == 't' else '-'}{pc}% · {price(lvl)}", f"tq:{kind}:{pid}:{pc}"))
            est.append(f"{pc}% → {price(lvl)} → <b>{usd(upnl(p, lvl), True)}</b>")
    rows_kb = [btns[i : i + 2] for i in range(0, len(btns), 2)]
    rows_kb.append([btn("✏️ Custom price", f"tc:{kind}:{pid}")])
    if cur is not None:
        rows_kb.append([btn(f"🗑 Clear {word.lower()}", f"tx:{kind}:{pid}")])
    rows_kb.append([btn("⬅ Back", f"pd:{pid}")])
    explain = (
        "closes the position automatically when the price reaches it, locking in profit."
        if kind == "t"
        else "closes the position automatically if the price moves against you this far, capping the loss."
    )
    where = ("above" if kind == "t" else "below") if p["side"] == "long" else ("below" if kind == "t" else "above")
    text = (
        f"{icon} <b>{word}</b> — {esc(p['market'])} {p['side'].upper()}\n\n"
        f"A {word.lower()} {explain}\nFor this {p['side']} it must be <b>{where}</b> the current price.\n\n"
        f"Mark {price(mk) if mk else 'n/a'} · current {word.lower()}: <b>{price(cur) if cur is not None else 'none'}</b>\n"
        + (("\n<b>Presets — price and result if hit:</b>\n" + "\n".join(est) + "\n") if est else "")
        + "\nPick a distance below, or send an exact price."
    )
    await show(t, text, kb(*rows_kb))


async def screen_orders(t: Target, link: dict) -> None:
    rows = await db.select(
        "orders",
        {
            "select": "id,market,side,size_usd,leverage,limit_price,tp_price,sl_price,created_at",
            "user_id": f"eq.{link['user_id']}",
            "status": "eq.open",
            "order_type": "eq.limit",
            "order": "created_at.desc",
            "limit": "10",
        },
    )
    if not rows:
        return await show(
            t,
            "🧾 <b>Orders</b>\n\nNo resting limit orders.\n\n"
            "💡 A limit order waits for the price you choose and fills automatically. Create one with Open trade → pick a market → "
            "<b>Set a limit price</b>.",
            kb([btn("➕ Open trade", "o")], [btn("🔄 Refresh", "or"), HOME_BTN]),
        )
    mids = await prices.get()
    lines, kbrows = [], []
    for o in rows:
        extra = []
        if o.get("tp_price") is not None:
            extra.append(f"🎯 {price(o['tp_price'])}")
        if o.get("sl_price") is not None:
            extra.append(f"🛑 {price(o['sl_price'])}")
        lp = float(o["limit_price"])
        mk = mids.get(o["market"])
        gap = f" · market {price(mk)} ({(lp / mk - 1) * 100:+.2f}% away)" if mk else ""
        lines.append(
            f"🕒 <b>{esc(o['market'])}</b> {'🟩' if o['side'] == 'long' else '🟥'} {o['side'].upper()} ×{o['leverage']} · {usd(o['size_usd'])} @ {price(lp)}{gap}"
            + (f"\n   {' · '.join(extra)}" if extra else "")
        )
        kbrows.append([btn(f"✖ Cancel {o['market']} {o['side'].upper()} @ {price(lp)}", f"xo:{o['id']}")])
    kbrows.append([btn("🔄 Refresh", "or"), HOME_BTN])
    await show(
        t,
        f"🧾 <b>Open limit orders ({len(rows)})</b>\n<i>They fill automatically when the market reaches the price — even when you're offline.</i>\n\n"
        + "\n\n".join(lines),
        kb(*kbrows),
    )


# --------------------------------------------------------------------------- tracked commands (queue -> result)


@dataclass
class Tracked:
    chat_id: int
    msg_id: Optional[int]
    t0: float
    pos_ids: list[str] = field(default_factory=list)
    kind: str = "close"


COMMANDS: dict[str, Tracked] = {}  # command_id -> where to report the result
SUPPRESS: dict[str, float] = {}  # position ids opened/closed via the bot (result message covers them)
PENDING: dict[int, tuple] = {}  # chat_id -> awaiting typed input ("ticker",) / ("size", market, side, lev)

DONE_KB = kb([btn("📊 Positions", "p"), HOME_BTN])


def chat_of(t: Target) -> int:
    return t.message.chat.id if isinstance(t, CallbackQuery) else t.chat.id


async def status_msg(t: Target, text: str) -> tuple[int, Optional[int]]:
    """Show a 'working…' line and return (chat_id, message_id) so the result can replace it."""
    if isinstance(t, CallbackQuery):
        await show(t, text)
        return t.message.chat.id, t.message.message_id
    sent = await t.answer(text)
    return t.chat.id, sent.message_id


async def queue_close(cb: CallbackQuery, link: dict, position_id: Optional[str]) -> None:
    chat_id = cb.message.chat.id
    if not link["can_close"]:
        return await show(cb, "Closing from Telegram is turned off for your account.", kb([HOME_BTN]))
    ids = [position_id] if position_id else [p["id"] for p in await open_positions(link["user_id"])]
    for i in ids:  # set before queueing so the watcher can't announce the close first
        SUPPRESS[i] = time.time()
    args: dict[str, Any] = {"p_chat_id": chat_id}
    if position_id:
        args["p_position_id"] = position_id
    try:
        res = await db.rpc("request_close", args)
    except DBError:
        for i in ids:
            SUPPRESS.pop(i, None)
        raise
    if not res.get("ok"):
        for i in ids:
            SUPPRESS.pop(i, None)
        return await show(cb, f"❌ {esc(res.get('message') or 'Could not queue the close.')}", DONE_KB)
    COMMANDS[res["command_id"]] = Tracked(chat_id, cb.message.message_id, time.monotonic(), ids, "close")
    await show(cb, "⏳ Already closing — waiting for the result…" if res.get("duplicate") else "⏳ Closing at market…")


async def queue_open(cb: CallbackQuery, market: str, side: str, lev: int, size: int, lp: float = 0.0) -> None:
    chat_id = cb.message.chat.id
    res = await db.rpc(
        "request_open",
        {
            "p_chat_id": chat_id,
            "p_market": market,
            "p_side": "long" if side == "L" else "short",
            "p_size_usd": size,
            "p_leverage": lev,
            "p_limit_price": lp if lp > 0 else None,
        },
    )
    if not res.get("ok"):
        return await show(cb, f"❌ {esc(res.get('message') or 'Could not place the order.')}", kb([btn("➕ Try again", "o"), HOME_BTN]))
    COMMANDS[res["command_id"]] = Tracked(chat_id, cb.message.message_id, time.monotonic(), [], "open")
    await show(cb, "⏳ Placing limit order…" if lp > 0 else "⏳ Placing order at market…")


async def queue_tpsl(t: Target, link: dict, pid: str, kind: str, new_price: Optional[float] = None, pct: Optional[float] = None) -> None:
    rows = await db.select("positions", {"select": POS_COLS, "id": f"eq.{pid}", "user_id": f"eq.{link['user_id']}", "status": "eq.open"})
    if not rows:
        return await show(t, "That position is no longer open.", kb([btn("📊 Positions", "p"), HOME_BTN]))
    p = rows[0]
    if pct is not None:
        mk = (await prices.get()).get(p["market"])
        if mk is None:
            return await show(t, "Price unavailable right now — try again.", kb([btn("⬅ Back", f"pd:{pid}")]))
        new_price = tpsl_price(p["side"], kind, mk, pct)
    tp, sl = p.get("tp_price"), p.get("sl_price")
    if kind == "t":
        tp = new_price
    else:
        sl = new_price
    res = await db.rpc("request_tpsl", {"p_chat_id": chat_of(t), "p_position_id": pid, "p_tp": tp, "p_sl": sl})
    if not res.get("ok"):
        return await show(t, f"❌ {esc(res.get('message') or 'Could not update TP/SL.')}", kb([btn("⬅ Back", f"pd:{pid}"), HOME_BTN]))
    chat_id, msg_id = await status_msg(t, "⏳ Updating TP/SL…")
    COMMANDS[res["command_id"]] = Tracked(chat_id, msg_id, time.monotonic(), [], "tpsl")


async def queue_cancel(cb: CallbackQuery, order_id: str) -> None:
    res = await db.rpc("request_cancel", {"p_chat_id": cb.message.chat.id, "p_order_id": order_id})
    if not res.get("ok"):
        return await show(cb, f"❌ {esc(res.get('message') or 'Could not cancel.')}", kb([btn("🧾 Orders", "or"), HOME_BTN]))
    COMMANDS[res["command_id"]] = Tracked(cb.message.chat.id, cb.message.message_id, time.monotonic(), [], "cancel")
    await show(cb, "⏳ Cancelling order…")


# --------------------------------------------------------------------------- handlers


async def need_link(m: Message) -> Optional[dict]:
    link = await get_link(m.chat.id)
    if not link:
        await m.answer(link_prompt())
    return link


async def do_link(m: Message, code: str) -> None:
    u = m.from_user
    name = " ".join(x for x in (u.first_name, u.last_name) if x) if u else ""
    res = await db.rpc(
        "link_account",
        {"p_code": code, "p_chat_id": m.chat.id, "p_username": u.username if u else None, "p_name": name or None},
    )
    if not res.get("ok"):
        return await m.answer(f"❌ {esc(res.get('message') or 'Could not link.')}")
    await m.answer(f"✅ Linked{' as <b>@' + esc(res['username']) + '</b>' if res.get('username') else ''}.")
    link = await get_link(m.chat.id)
    if link:
        await screen_home(m, link)


@router.message(CommandStart())
async def h_start(m: Message, command: CommandObject) -> None:
    if command.args:
        return await do_link(m, command.args.strip())
    link = await get_link(m.chat.id)
    if link:
        return await screen_home(m, link)
    await m.answer(
        f"🏦 <b>Welcome to {esc(BRAND)}</b>\n\n"
        "Trade and manage your challenge from Telegram:\n"
        "• ➕ open market &amp; limit trades\n"
        "• 🟩🟥 live positions with PnL meters\n"
        "• 🎯 take-profit / 🛑 stop-loss and one-tap close\n"
        "• 🏦 evaluation progress and risk limits\n"
        "• 🔔 alerts when positions open, close or get close to a limit\n\n"
        "<b>Get started in 2 steps</b>\n"
        f'1️⃣ Open the <a href="{esc(DASHBOARD)}">dashboard</a>, sign in and generate a <b>link code</b>\n'
        "2️⃣ Send it here: <code>/link CODE</code>\n\n"
        "<i>Codes expire after 10 minutes. Only use this bot in a private chat.</i>",
        reply_markup=kb([url_btn("🌐 Open " + BRAND)]),
    )


@router.message(Command("help", "guide"))
async def h_help(m: Message) -> None:
    await screen_guide(m)


@router.message(Command("link"))
async def h_link(m: Message, command: CommandObject) -> None:
    if not command.args:
        return await m.answer("Usage: <code>/link CODE</code> — generate the code on your dashboard.")
    await do_link(m, command.args.strip())


@router.message(Command("home", "menu"))
async def h_home(m: Message) -> None:
    if link := await need_link(m):
        await screen_home(m, link)


@router.message(Command("positions"))
async def h_positions(m: Message) -> None:
    if link := await need_link(m):
        await screen_positions(m, link)


@router.message(Command("trade", "open"))
async def h_trade(m: Message) -> None:
    if link := await need_link(m):
        await screen_markets(m, link)


@router.message(Command("orders"))
async def h_orders(m: Message) -> None:
    if link := await need_link(m):
        await screen_orders(m, link)


@router.message(Command("account", "challenge"))
async def h_account(m: Message) -> None:
    if link := await need_link(m):
        await screen_account(m, link)


@router.message(Command("history"))
async def h_history(m: Message) -> None:
    if link := await need_link(m):
        await screen_history(m, link)


@router.message(Command("prices"))
async def h_prices(m: Message) -> None:
    await screen_prices(m)


@router.message(Command("settings"))
async def h_settings(m: Message) -> None:
    if link := await need_link(m):
        await screen_settings(m, link)


@router.message(Command("close"))
async def h_close(m: Message) -> None:
    if link := await need_link(m):
        await screen_positions(m, link)


@router.message(Command("closeall"))
async def h_closeall(m: Message) -> None:
    if link := await need_link(m):
        pos = await open_positions(link["user_id"])
        if not pos:
            return await m.answer("No open positions.")
        await m.answer(f"Close <b>all {len(pos)}</b> open positions at market?", reply_markup=CONFIRM_ALL)


@router.message(Command("notify"))
async def h_notify(m: Message, command: CommandObject) -> None:
    link = await need_link(m)
    if not link:
        return
    arg = (command.args or "").strip().lower()
    if arg not in ("on", "off"):
        return await m.answer(f"Alerts are <b>{'on' if link['notify'] else 'off'}</b>. Use <code>/notify on</code> or <code>/notify off</code>.")
    await db.patch("telegram_links", {"chat_id": f"eq.{m.chat.id}"}, {"notify": arg == "on"})
    await m.answer(f"Alerts turned <b>{arg}</b>.")


@router.message(Command("unlink"))
async def h_unlink(m: Message) -> None:
    if await need_link(m):
        await m.answer("Disconnect this chat from your account?", reply_markup=UNLINK_KB)


@router.message(Command("stats"))
async def h_stats(m: Message) -> None:
    if m.chat.id not in ADMINS:
        return
    statuses = ("pending_payment", "phase1", "phase2", "funded", "failed")
    counts = await asyncio.gather(
        db.count("profiles"),
        db.count("telegram_links"),
        db.count("payouts", {"status": "in.(requested,approved)"}),
        *[db.count("challenges", {"status": f"eq.{s}"}) for s in statuses],
    )
    users, linked, payouts, *per = counts
    pos = await db.select("positions", {"select": "market,side,size_usd", "status": "eq.open"})
    expo: dict[str, dict[str, float]] = defaultdict(lambda: {"long": 0.0, "short": 0.0})
    for p in pos:
        expo[p["market"]][p["side"]] += float(p["size_usd"])
    lines = [
        "<b>📊 Stats</b>",
        f"Users {users} · Telegram linked {linked}",
        "Challenges: " + " · ".join(f"{s.replace('_', ' ')} {n}" for s, n in zip(statuses, per)),
        f"Payouts waiting: {payouts}",
        f"Open positions: {len(pos)}",
    ]
    for mk, d in sorted(expo.items()):
        lines.append(f"  {esc(mk)}  long {usd(d['long'])} / short {usd(d['short'])}")
    await m.answer("\n".join(lines))


CONFIRM_ALL = kb([btn("Yes, close all", "cay"), btn("Cancel", "x")])
UNLINK_KB = kb([btn("Yes, unlink", "uly"), btn("Cancel", "x")])


@router.callback_query()
async def on_cb(cb: CallbackQuery) -> None:
    parts = (cb.data or "").split(":")
    act = parts[0]
    link = await get_link(cb.message.chat.id)
    if not link:
        await cb.answer()
        return await show(cb, link_prompt())
    await cb.answer("Updated" if act in ("h", "p", "a", "hi", "pr", "or") else None)

    if act in ("h", "x"):
        PENDING.pop(cb.message.chat.id, None)
        await screen_home(cb, link)
    elif act == "p":
        await screen_positions(cb, link)
    elif act == "pd":
        await screen_position(cb, link, parts[1])
    elif act == "a":
        await screen_account(cb, link)
    elif act == "hi":
        await screen_history(cb, link)
    elif act == "pr":
        await screen_prices(cb)
    elif act == "g":
        await screen_guide(cb, parts[1] if len(parts) > 1 else None)
    elif act == "s":
        await screen_settings(cb, link)
    elif act == "sn":
        await db.patch("telegram_links", {"chat_id": f"eq.{cb.message.chat.id}"}, {"notify": not link["notify"]})
        link["notify"] = not link["notify"]
        await screen_settings(cb, link)
    elif act == "ul":
        await show(cb, "Disconnect this chat from your account?", UNLINK_KB)
    elif act == "uly":
        res = await db.rpc("unlink", {"p_chat_id": cb.message.chat.id})
        await show(cb, "Unlinked. Use /link with a new code to reconnect." if res.get("ok") else "This chat wasn't linked.")
    # ---- closing
    elif act == "c":  # ask to close one
        rows = await db.select("positions", {"select": POS_COLS, "id": f"eq.{parts[1]}", "user_id": f"eq.{link['user_id']}", "status": "eq.open"})
        if not rows:
            return await show(cb, "That position is already closed.", DONE_KB)
        mids = await prices.get()
        await show(
            cb,
            "Close this position at market?\n\n" + pos_block(rows[0], mids.get(rows[0]["market"])),
            kb([btn("✅ Yes, close", f"cy:{parts[1]}"), btn("✖ Cancel", f"pd:{parts[1]}")]),
        )
    elif act == "cy":
        await queue_close(cb, link, parts[1])
    elif act == "ca":
        pos = await open_positions(link["user_id"])
        if not pos:
            return await show(cb, "No open positions.", kb([btn("➕ Open trade", "o"), HOME_BTN]))
        await show(cb, f"Close <b>all {len(pos)}</b> open positions at market?", CONFIRM_ALL)
    elif act == "cay":
        await queue_close(cb, link, None)
    # ---- opening (market / limit)
    elif act == "o":
        PENDING.pop(cb.message.chat.id, None)
        await screen_markets(cb, link)
    elif act == "ot":
        PENDING[cb.message.chat.id] = ("ticker", time.time())
        await show(cb, "Send the ticker you want to trade (e.g. <code>DOGE</code>).", kb([btn("✖ Cancel", "o")]))
    elif act == "ot2":
        PENDING[cb.message.chat.id] = ("limit", parts[1], time.time())
        await show(cb, f"Send the limit price for <b>{esc(parts[1])}</b> (e.g. <code>67000</code>).", kb([btn("✖ Cancel", f"om:{parts[1]}")]))
    elif act == "om":
        await screen_side(cb, parts[1], lp_of(parts, 2))
    elif act == "os":
        await screen_leverage(cb, link, parts[1], parts[2], lp_of(parts, 3))
    elif act == "ol":
        await screen_size(cb, link, parts[1], parts[2], int(parts[3]), lp_of(parts, 4))
    elif act == "oc":
        PENDING[cb.message.chat.id] = ("size", parts[1], parts[2], int(parts[3]), lp_of(parts, 4), time.time())
        await show(cb, "Send the position size in USD (e.g. <code>250</code>). Minimum $10.", kb([btn("✖ Cancel", "o")]))
    elif act == "oz":
        await screen_confirm(cb, parts[1], parts[2], int(parts[3]), int(parts[4]), lp_of(parts, 5), link)
    elif act == "oy":
        if not link["can_trade"]:
            return await show(cb, "Opening positions from Telegram is turned off for your account.", kb([HOME_BTN]))
        await queue_open(cb, parts[1], parts[2], int(parts[3]), int(parts[4]), lp_of(parts, 5))
    # ---- resting orders
    elif act == "or":
        await screen_orders(cb, link)
    elif act == "xo":
        await queue_cancel(cb, parts[1])
    # ---- take profit / stop loss
    elif act == "tp":
        await screen_tpsl(cb, link, parts[1], parts[2])
    elif act == "tq":
        await queue_tpsl(cb, link, parts[2], parts[1], pct=float(parts[3]))
    elif act == "tx":
        await queue_tpsl(cb, link, parts[2], parts[1], None)
    elif act == "tc":
        PENDING[cb.message.chat.id] = ("tpsl", parts[1], parts[2], time.time())
        word = "take-profit" if parts[1] == "t" else "stop-loss"
        await show(cb, f"Send the {word} price (e.g. <code>67000</code>).", kb([btn("✖ Cancel", f"pd:{parts[2]}")]))


@router.message(F.text & ~F.text.startswith("/"))
async def h_text(m: Message) -> None:
    text = (m.text or "").strip()
    pend = PENDING.get(m.chat.id)
    if pend and time.time() - pend[-1] < 300:
        PENDING.pop(m.chat.id, None)
        link = await get_link(m.chat.id)
        if not link:
            return await m.answer(link_prompt())
        kind = pend[0]
        if kind == "ticker":
            market = resolve_market(await prices.get(), text)
            if not market:
                return await m.answer("Unknown market. Try the exact ticker, e.g. <code>DOGE</code>.", reply_markup=kb([btn("⬅ Markets", "o")]))
            return await screen_side(m, market)
        try:
            val = float(text.replace("$", "").replace(",", ""))
        except ValueError:
            return await m.answer("Send a number, e.g. <code>250</code>.", reply_markup=kb([btn("✖ Cancel", "o")]))
        if kind == "limit":
            if val <= 0:
                return await m.answer("The price must be above 0.", reply_markup=kb([btn("✖ Cancel", "o")]))
            return await screen_side(m, pend[1], val)
        if kind == "tpsl":
            if val <= 0:
                return await m.answer("The price must be above 0.", reply_markup=kb([btn("⬅ Back", f"pd:{pend[2]}")]))
            return await queue_tpsl(m, link, pend[2], pend[1], val)
        if kind == "size":
            _, market, side, lev, lp, _t = pend
            size = int(val)
            s = await snapshot(link)
            maxn = int(s["available"] * lev) if s.get("plan") else 0
            if size < 10 or size > maxn:
                return await m.answer(
                    f"Size must be between $10 and {usd(maxn)} at ×{lev}.",
                    reply_markup=kb([btn("⬅ Back", f"ol:{market}:{side}:{lev}:{lp_s(lp)}")]),
                )
            return await screen_confirm(m, market, side, lev, size, lp, link)
    if re.fullmatch(r"[A-Za-z0-9]{4}[- ]?[A-Za-z0-9]{4}", text) and not await get_link(m.chat.id):
        return await do_link(m, text)
    await m.answer("Tap /home to open the menu.")


async def on_error(event: ErrorEvent) -> bool:
    log.error("handler error: %r", event.exception, exc_info=event.exception)
    upd = event.update
    chat_id = None
    if upd.message:
        chat_id = upd.message.chat.id
    elif upd.callback_query and upd.callback_query.message:
        chat_id = upd.callback_query.message.chat.id
        with suppress(Exception):
            await upd.callback_query.answer()
    if chat_id:
        await send(chat_id, "⚠️ Something went wrong on my side. Please try again in a moment.", reply_markup=kb([HOME_BTN]))
    return True


# --------------------------------------------------------------------------- watcher (alerts)

SNAPS: dict[str, Optional[dict[str, Any]]] = {}
OPEN: list[dict] = []
WARNED: dict[tuple[str, str], bool] = {}
LAST_TICK = 0.0
STARTED = time.time()


def changes(name: str, rows: list[dict], sig) -> list[tuple[Any, dict]]:
    """Diff rows against the previous poll. Returns [(old_signature, row)]; first poll only records."""
    prev = SNAPS.get(name)
    cur = {r["id"]: sig(r) for r in rows}
    SNAPS[name] = cur
    if prev is None:
        return []
    return [(prev.get(r["id"]), r) for r in rows if prev.get(r["id"]) != cur[r["id"]]]


async def reply_to(t: Tracked, text: str, markup: Optional[InlineKeyboardMarkup] = None) -> None:
    if t.msg_id:
        try:
            await bot.edit_message_text(text, chat_id=t.chat_id, message_id=t.msg_id, reply_markup=markup)
            return
        except TelegramAPIError:
            pass
    await send(t.chat_id, text, reply_markup=markup)


def done_text(result: dict) -> str:
    op = result.get("opened")
    if op:
        return (
            f"✅ <b>Position opened</b>\n\n{'🟩' if op['side'] == 'long' else '🟥'} <b>{op['side'].upper()} {esc(op['market'])}</b> ×{op['leverage']}\n"
            f"Size {usd(op['size_usd'])} · margin {usd(op['margin'])}\nEntry {price(op['entry_price'])}\n\n"
            "💡 Tap <b>Positions</b> to set 🎯 take-profit / 🛑 stop-loss."
        )
    rs = result.get("resting")
    if rs:
        return (
            f"🕒 <b>Limit order placed</b>\n\n{rs['side'].upper()} {esc(rs['market'])} ×{rs['leverage']} · {usd(rs['size_usd'])} @ {price(rs['limit_price'])}\n"
            "It fills automatically when the price is reached, even if you're offline. See it under 🧾 Orders."
        )
    ts = result.get("tpsl")
    if ts:
        tp = price(ts["tp"]) if ts.get("tp") is not None else "none"
        sl = price(ts["sl"]) if ts.get("sl") is not None else "none"
        return f"✅ <b>TP/SL updated</b> — {esc(ts['market'])} {ts['side'].upper()}\n🎯 Take profit {tp}\n🛑 Stop loss {sl}"
    cn = result.get("cancelled")
    if cn:
        return f"✅ <b>Order cancelled</b> — {esc(cn['market'])} {cn['side'].upper()} @ {price(cn['limit_price'])}"
    closed = result.get("closed") or []
    if not closed:
        return "Nothing to close — those positions were already closed."
    lines = []
    for c in closed[:12]:
        pl = float(c["realized_pnl"])
        ent = c.get("entry_price")
        path = f"{price(ent)} → {price(c['exit_price'])} ({(float(c['exit_price']) / float(ent) - 1) * 100:+.2f}%)" if ent else f"exit {price(c['exit_price'])}"
        lines.append(f"{sq(pl)} <b>{esc(c['market'])}</b> {c['side'].upper()} · {path} · <b>{usd(pl, True)}</b>")
    total = float(result.get("total_pnl") or 0)
    head = f"✅ <b>Closed {len(closed)} position{'s' if len(closed) != 1 else ''}</b>"
    return head + "\n\n" + "\n".join(lines) + f"\n\nTotal realized {sq(total)} <b>{usd(total, True)}</b>"


async def check_commands() -> None:
    if not COMMANDS:
        return
    rows = await db.select("bot_commands", {"select": "id,status,error,result", "id": f"in.({','.join(COMMANDS)})"})
    seen = {r["id"]: r for r in rows}
    for cid, t in list(COMMANDS.items()):
        r = seen.get(cid)
        if r and r["status"] == "done":
            COMMANDS.pop(cid, None)
            res = r.get("result") or {}
            for c in res.get("closed") or []:
                SUPPRESS[c["position_id"]] = time.time()
            if res.get("opened"):
                SUPPRESS[res["opened"]["position_id"]] = time.time()
            await reply_to(t, done_text(res), DONE_KB)
        elif r and r["status"] == "failed":
            COMMANDS.pop(cid, None)
            for i in t.pos_ids:
                SUPPRESS.pop(i, None)
            verb = {"open": "place the order", "tpsl": "update TP/SL", "cancel": "cancel the order"}.get(t.kind, "close")
            await reply_to(t, f"❌ Couldn't {verb}: {esc(r.get('error') or 'unknown error')}", DONE_KB)
        elif time.monotonic() - t.t0 > 240:
            COMMANDS.pop(cid, None)
            for i in t.pos_ids:
                SUPPRESS.pop(i, None)
            await reply_to(t, "⏳ Still processing. Check Positions in a minute.", DONE_KB)


async def recover_commands() -> None:
    rows = await db.select(
        "bot_commands",
        {"select": "id,chat_id,kind", "status": "in.(pending,processing)", "created_at": f"gte.{iso(now_utc() - timedelta(minutes=10))}"},
    )
    for r in rows:
        COMMANDS.setdefault(r["id"], Tracked(r["chat_id"], None, time.monotonic(), [], {"set_tpsl": "tpsl", "cancel_order": "cancel"}.get(r.get("kind"), r.get("kind") or "close")))


def close_reason(p: dict) -> str:
    """Infer why a position closed from its exit price vs. its TP/SL."""
    if p["status"] != "closed" or p.get("exit_price") is None:
        return ""
    ex, long = float(p["exit_price"]), p["side"] == "long"
    tp, sl = p.get("tp_price"), p.get("sl_price")
    if tp is not None and (ex >= float(tp) if long else ex <= float(tp)):
        return " · 🎯 take profit hit"
    if sl is not None and (ex <= float(sl) if long else ex >= float(sl)):
        return " · 🛑 stop loss hit"
    return ""


async def check_positions(by_user: dict[str, dict]) -> None:
    global OPEN
    since = iso(now_utc() - timedelta(minutes=15))
    rows = await db.select("positions", {"select": POS_COLS, "or": f"(status.eq.open,closed_at.gte.{since})"})
    OPEN = [p for p in rows if p["status"] == "open"]
    for pid in [k for k, t in SUPPRESS.items() if time.time() - t > 900]:
        SUPPRESS.pop(pid, None)
    opening = {t.chat_id for t in COMMANDS.values() if t.kind == "open"}
    for old, p in changes("positions", rows, lambda r: r["status"]):
        link = by_user.get(p["user_id"])
        if not link or not link["notify"]:
            continue
        if p["status"] == "open":
            if old is None and p["id"] not in SUPPRESS and link["chat_id"] not in opening:
                await send(
                    link["chat_id"],
                    f"📈 <b>Position opened</b>\n{'🟩' if p['side'] == 'long' else '🟥'} <b>{esc(p['market'])}</b> {p['side'].upper()} ×{p['leverage']}\n"
                    f"Size {usd(p['size_usd'])} · margin {usd(p['margin'])} · entry {price(p['entry_price'])}\n"
                    "💡 Set 🎯 TP / 🛑 SL from Positions.",
                    reply_markup=kb([btn("📊 Positions", "p")]),
                )
        elif old in (None, "open") and p["id"] not in SUPPRESS:
            pl = float(p.get("realized_pnl") or 0)
            title = "💥 <b>LIQUIDATED</b>" if p["status"] == "liquidated" else f"{sq(pl)} <b>Position closed</b>{close_reason(p)}"
            margin = float(p.get("margin") or 0)
            roi = f" ({pl / margin * 100:+.1f}% on margin)" if margin else ""
            move = (float(p["exit_price"]) / float(p["entry_price"]) - 1) * 100 if p.get("exit_price") and float(p["entry_price"]) else 0.0
            await send(
                link["chat_id"],
                f"{title}\n<b>{esc(p['market'])}</b> {p['side'].upper()} ×{p['leverage']}\n"
                f"{price(p['entry_price'])} → {price(p['exit_price'])} ({move:+.2f}%)\n"
                f"Realized PnL <b>{usd(pl, True)}</b>{roi}",
                reply_markup=kb([btn("🏦 Account", "a"), btn("📜 History", "hi")]),
            )


async def challenge_event(old: Optional[tuple], ch: dict, by_user: dict[str, dict]) -> None:
    plan = ch.get("challenge_plans") or {}
    title = esc(plan_title(plan)) if plan.get("size_usd") is not None else "your"
    st = ch["status"]
    msg: Optional[str] = None
    if st == "phase1" and (old is None or old[0] == "pending_payment"):
        msg = f"✅ Your {title} challenge is live. Good luck!"
        await alert_admins(f"💰 New challenge: {title} · {await username(ch['user_id'])}")
    elif st == "phase2":
        msg = f"🎉 <b>Phase 1 passed!</b> Phase 2 has started — balance reset to {usd(ch['starting_balance'])}."
    elif st == "funded":
        msg = "🏆 <b>You're funded!</b> You passed the evaluation."
    elif st == "failed":
        msg = f"❌ <b>Challenge failed</b>\n{esc(ch.get('fail_reason') or 'Rules breached')}"
    link = by_user.get(ch["user_id"])
    if msg and link and link["notify"]:
        await send(link["chat_id"], msg, reply_markup=kb([btn("🏦 Account", "a")]))


async def risk_alerts(chs: list[dict], by_user: dict[str, dict]) -> None:
    active = [c for c in chs if c["status"] in ACTIVE and c.get("challenge_plans")]
    if not active:
        return
    mids = await prices.get() if OPEN else {}
    by_ch: dict[str, list[dict]] = defaultdict(list)
    for p in OPEN:
        by_ch[p["challenge_id"]].append(p)
    for ch in active:
        link = by_user.get(ch["user_id"])
        if not link or not link["notify"]:
            continue
        plan = ch["challenge_plans"]
        m = metrics(ch, plan, by_ch.get(ch["id"], []), mids)
        if m["stale"]:
            continue
        checks = [("dd", m["dd_used"], "Drawdown", m["dd_pct"], plan["max_drawdown_pct"])]
        if m["has_daily"]:
            checks.append(("daily", m["dl_used"], "Daily loss", m["dl_pct"], plan["max_daily_loss_pct"]))
        for kind, used, lbl, pct, lim in checks:
            key = (ch["id"], kind)
            if used >= WARN_AT:
                if key not in WARNED:
                    WARNED[key] = True
                    await send(
                        link["chat_id"],
                        f"⚠️ <b>{lbl} at {used * 100:.0f}% of your limit</b>\n{risk_bar(used)}\n"
                        f"{pct:.2f}% of {float(lim):g}% allowed · equity {usd(m['equity'])}\n"
                        "Consider reducing risk — close positions or tighten stop-losses.",
                        reply_markup=kb([btn("🏦 Account", "a"), btn("📊 Positions", "p")]),
                    )
            elif used < WARN_AT - 0.15:
                WARNED.pop(key, None)  # re-arm
        if is_eval(ch, plan) and plan.get("eval_days"):
            start = parse_ts(ch.get("started_at") or ch.get("created_at"))
            if start:
                ends = start + timedelta(days=float(plan["eval_days"]))
                key = (ch["id"], "eval24")
                if timedelta(0) < ends - now_utc() < timedelta(hours=24) and key not in WARNED:
                    WARNED[key] = True
                    await send(link["chat_id"], f"⏰ <b>Your evaluation ends in {left(ends)}.</b> Check your win rate and trading days.", reply_markup=kb([btn("🏦 Account", "a")]))


async def check_orders(by_user: dict[str, dict]) -> None:
    since = iso(now_utc() - timedelta(minutes=15))
    rows = await db.select(
        "orders",
        {
            "select": "id,user_id,market,side,limit_price,status",
            "order_type": "eq.limit",
            "or": f"(status.eq.open,created_at.gte.{since})",
        },
    )
    for old, o in changes("orders", rows, lambda r: r["status"]):
        link = by_user.get(o["user_id"])
        if o["status"] == "rejected" and old in ("open", "filled") and link and link["notify"]:
            await send(
                link["chat_id"],
                f"⚠️ Limit order rejected: <b>{esc(o['market'])}</b> {o['side'].upper()} @ {price(o['limit_price'])}\n"
                "The price was reached but the order couldn't open (max positions, margin or leverage).",
                reply_markup=kb([btn("🧾 Orders", "or")]),
            )


async def check_challenges(by_user: dict[str, dict]) -> None:
    since = iso(now_utc() - timedelta(minutes=15))
    rows = await db.select(
        "challenges",
        {"select": CH_COLS, "or": f"(status.in.(pending_payment,phase1,phase2,funded),ended_at.gte.{since})"},
    )
    for old, ch in changes("challenges", rows, lambda r: (r["status"], r["phase"])):
        await challenge_event(old, ch, by_user)
    await risk_alerts(rows, by_user)


async def check_payouts(by_user: dict[str, dict]) -> None:
    since = iso(now_utc() - timedelta(days=7))
    rows = await db.select(
        "payouts",
        {
            "select": "id,user_id,amount_eth,to_address,status,paid_tx_hash",
            "or": f"(status.in.(requested,approved),requested_at.gte.{since})",
        },
    )
    for old, p in changes("payouts", rows, lambda r: r["status"]):
        amount, to = eth(p["amount_eth"]), short(p["to_address"])
        if p["status"] == "requested" and old is None:
            await alert_admins(f"💸 Payout request: <b>{amount}</b> → <code>{esc(to)}</code> · {await username(p['user_id'])}")
        texts = {
            "requested": f"📨 Payout requested: {amount} → <code>{esc(to)}</code>",
            "approved": f"✅ Payout approved: {amount} → <code>{esc(to)}</code>",
            "paid": f"💸 Payout sent: <b>{amount}</b> → <code>{esc(to)}</code>"
            + (f"\nTx: <code>{esc(p['paid_tx_hash'])}</code>" if p.get("paid_tx_hash") else ""),
            "rejected": f"❌ Payout request of {amount} was rejected.",
        }
        link = by_user.get(p["user_id"])
        if link and link["notify"] and p["status"] in texts:
            await send(link["chat_id"], texts[p["status"]])


async def watcher() -> None:
    global LAST_TICK
    with suppress(Exception):
        await recover_commands()
    while True:
        t0 = time.monotonic()
        try:
            links = await db.select("telegram_links", {"select": "user_id,chat_id,notify"})
            by_user = {l["user_id"]: l for l in links}
            await check_commands()
            await check_positions(by_user)
            await check_orders(by_user)
            await check_challenges(by_user)
            await check_payouts(by_user)
            LAST_TICK = time.time()
        except Exception as e:  # noqa: BLE001
            log.error("watcher tick failed: %r", e)
        await asyncio.sleep(max(1.0, POLL_SECONDS - (time.monotonic() - t0)))


# --------------------------------------------------------------------------- web (keep-alive) + main


async def health(_: web.Request) -> web.Response:
    return web.json_response(
        {"ok": True, "uptime_s": int(time.time() - STARTED), "last_tick_s": int(time.time() - LAST_TICK) if LAST_TICK else None}
    )


async def probe_schema() -> None:
    try:
        await db.rpc("unlink", {"p_chat_id": 0})  # harmless: returns not_linked
        await db.rpc("request_open", {"p_chat_id": 0, "p_market": "BTC", "p_side": "long", "p_size_usd": 10, "p_leverage": 1})  # not_linked
        log.info("Supabase bot wrappers reachable")
    except DBError as e:
        log.error("Cannot call public.bot_* functions (%s). Check SUPABASE_URL / service role key / that the migration ran.", e)


async def main() -> None:
    dp = Dispatcher()
    dp.include_router(router)
    dp.errors.register(on_error)

    app = web.Application()
    app.router.add_get("/", health)
    app.router.add_get("/health", health)
    runner = web.AppRunner(app)
    await runner.setup()
    await web.TCPSite(runner, "0.0.0.0", PORT).start()
    log.info("health server on :%s", PORT)

    await probe_schema()
    await bot.set_my_commands(
        [
            BotCommand(command="home", description="Main menu"),
            BotCommand(command="trade", description="Open a position"),
            BotCommand(command="positions", description="Positions, TP/SL, close"),
            BotCommand(command="orders", description="Resting limit orders"),
            BotCommand(command="account", description="Challenge status and risk limits"),
            BotCommand(command="history", description="Last closed trades"),
            BotCommand(command="prices", description="Live market prices"),
            BotCommand(command="settings", description="Alerts and link settings"),
            BotCommand(command="help", description="Help"),
        ]
    )
    await bot.delete_webhook(drop_pending_updates=False)
    task = asyncio.create_task(watcher())
    try:
        await dp.start_polling(bot, allowed_updates=["message", "callback_query"])
    finally:
        task.cancel()
        await db.http.aclose()
        await prices.http.aclose()
        await runner.cleanup()
        await bot.session.close()


if __name__ == "__main__":
    asyncio.run(main())
