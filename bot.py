"""
Nexor Telegram bot
------------------
Tracks positions / challenge risk from the Dyorly Supabase project, pushes alerts,
and queues "close" commands through bot.request_close (executed by the bot-executor
edge function). Runs long-polling + a tiny HTTP server so Render's free tier can be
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
from typing import Any, Optional

import httpx
from aiogram import Bot, Dispatcher, F, Router
from aiogram.client.default import DefaultBotProperties
from aiogram.enums import ParseMode
from aiogram.exceptions import TelegramAPIError, TelegramForbiddenError, TelegramRetryAfter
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
BRAND = os.getenv("BRAND_NAME", "Nexor")
DASHBOARD = os.getenv("DASHBOARD_URL", "https://nexorlive.online")
PORT = int(os.getenv("PORT", "10000"))
WARN_AT = float(os.getenv("RISK_WARN_PCT", "80")) / 100

ACTIVE = ("phase1", "phase2", "funded")
STATUS_LABEL = {
    "pending_payment": "Awaiting payment",
    "phase1": "Phase 1",
    "phase2": "Phase 2",
    "funded": "Funded",
    "failed": "Failed",
}

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
logging.getLogger("httpx").setLevel(logging.WARNING)
log = logging.getLogger("nexor-bot")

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

    async def rpc(self, fn: str, args: dict, schema: str = "bot") -> Any:
        return (await self._req("POST", f"/rpc/{fn}", json=args, headers={"Content-Profile": schema})).json()


class Prices:
    """Hyperliquid mid prices (same feed the bot-executor uses)."""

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
        # never serve prices older than a minute
        return self.mids if time.monotonic() - self.at < 60 else {}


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


def bar(frac: float, n: int = 10) -> str:
    k = round(max(0.0, min(1.0, frac)) * n)
    return "▰" * k + "▱" * (n - k)


def now_utc() -> datetime:
    return datetime.now(timezone.utc)


def iso(dt: datetime) -> str:
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


def upnl(p: dict, mark: float) -> float:
    """Same formula as the bot-executor / trade function."""
    return (mark - float(p["entry_price"])) * float(p["qty"]) * (1 if p["side"] == "long" else -1)


def pos_block(p: dict, mark: Optional[float]) -> str:
    head = f"<b>{esc(p['market'])}</b> {p['side'].upper()} ×{p['leverage']} · {usd(p['size_usd'])}"
    if mark is None:
        return f"⚪ {head}\n   Entry {price(p['entry_price'])} · mark n/a"
    pl = upnl(p, mark)
    margin = float(p.get("margin") or 0)
    roi = f" ({pl / margin * 100:+.1f}% on margin)" if margin else ""
    return (
        f"{dot(pl)} {head}\n   Entry {price(p['entry_price'])} → {price(mark)}\n"
        f"   PnL <b>{usd(pl, True)}</b>{roi}"
    )


def metrics(ch: dict, plan: dict, pos: list[dict], mids: dict[str, float]) -> dict:
    """Mirrors the executor's risk rules (static drawdown from start, daily loss from day-start equity)."""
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
    dl_lim = start * float(plan["max_daily_loss_pct"]) / 100
    dd_loss, dl_loss = max(0.0, start - equity), max(0.0, day_start - equity)
    return {
        "equity": equity,
        "upnl": open_pnl,
        "stale": stale,
        "dd_used": dd_loss / dd_lim if dd_lim else 0.0,
        "dl_used": dl_loss / dl_lim if dl_lim else 0.0,
        "dd_pct": dd_loss / start * 100 if start else 0.0,
        "dl_pct": dl_loss / start * 100 if start else 0.0,
    }


def account_block(ch: dict, plan: dict, pos: list[dict], mids: dict[str, float]) -> str:
    st = ch["status"]
    head = f"<b>{usd(plan['size_usd'])} · {STATUS_LABEL.get(st, esc(st))}</b>"
    if st == "pending_payment":
        return head + "\nWaiting for payment confirmation."
    if st == "failed":
        return head + f"\n{esc(ch.get('fail_reason') or 'Rules breached')}"
    m = metrics(ch, plan, pos, mids)
    start = float(ch["starting_balance"])
    lines = [
        head,
        f"Equity <b>{usd(m['equity'])}</b> · balance {usd(ch['balance'])} · open PnL {usd(m['upnl'], True)}",
    ]
    target = plan.get("phase1_target_pct") if ch["phase"] == 1 else plan.get("phase2_target_pct") if ch["phase"] == 2 else None
    if target:
        gain = (float(ch["balance"]) - start) / start * 100
        lines.append(f"Target  {bar(gain / float(target))} {gain:.1f}% of {float(target):g}%")
        if gain >= float(target) and pos:
            lines.append("↳ Target reached — close open positions to advance.")
    lines.append(f"Daily   {bar(m['dl_used'])} {m['dl_pct']:.2f}% of {float(plan['max_daily_loss_pct']):g}%")
    lines.append(f"Drawdn  {bar(m['dd_used'])} {m['dd_pct']:.2f}% of {float(plan['max_drawdown_pct']):g}%")
    if m["stale"]:
        lines.append("<i>Some prices unavailable — open PnL is partial.</i>")
    return "\n".join(lines)


# --------------------------------------------------------------------------- telegram helpers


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


async def alert_admins(text: str) -> None:
    for cid in ADMINS:
        await send(cid, text)


# --------------------------------------------------------------------------- data helpers


async def get_link(chat_id: int) -> Optional[dict]:
    rows = await db.select(
        "telegram_links",
        {"select": "user_id,chat_id,notify,can_close", "chat_id": f"eq.{chat_id}"},
    )
    return rows[0] if rows else None


POS_COLS = "id,user_id,challenge_id,market,side,size_usd,leverage,margin,entry_price,exit_price,qty,realized_pnl,status,opened_at,closed_at"


async def open_positions(user_id: str) -> list[dict]:
    return await db.select(
        "positions",
        {"select": POS_COLS, "user_id": f"eq.{user_id}", "status": "eq.open", "order": "opened_at.desc"},
    )


PLAN_COLS = "challenge_plans(size_usd,max_daily_loss_pct,max_drawdown_pct,phase1_target_pct,phase2_target_pct)"
CH_COLS = f"id,user_id,status,phase,starting_balance,balance,day_start_equity,day_started_on,fail_reason,{PLAN_COLS}"

_names: dict[str, str] = {}


async def username(user_id: str) -> str:
    if user_id not in _names:
        rows = await db.select("profiles", {"select": "username", "id": f"eq.{user_id}"})
        _names[user_id] = "@" + rows[0]["username"] if rows and rows[0].get("username") else user_id[:8]
    return _names[user_id]


# --------------------------------------------------------------------------- command handlers


HELP = (
    f"<b>{esc(BRAND)} bot</b>\n\n"
    "/positions — open positions with live PnL\n"
    "/account — challenge status, targets and risk limits\n"
    "/history — last closed trades\n"
    "/prices — live market prices\n"
    "/close — close a position (or all)\n"
    "/notify on|off — alerts on or off\n"
    "/unlink — disconnect this chat"
)


async def need_link(m: Message) -> Optional[dict]:
    link = await get_link(m.chat.id)
    if not link:
        await m.answer(
            f'Link your account first: generate a code on the <a href="{esc(DASHBOARD)}">dashboard</a>, '
            "then send <code>/link CODE</code>."
        )
    return link


async def do_link(m: Message, code: str) -> None:
    u = m.from_user
    name = " ".join(x for x in (u.first_name, u.last_name) if x) if u else ""
    res = await db.rpc(
        "link_account",
        {"p_code": code, "p_chat_id": m.chat.id, "p_username": u.username if u else None, "p_name": name or None},
    )
    if res.get("ok"):
        who = f" as <b>@{esc(res['username'])}</b>" if res.get("username") else ""
        await m.answer(f"✅ Linked{who}.\n\n{HELP}")
    else:
        await m.answer(f"❌ {esc(res.get('message') or 'Could not link.')}")


@router.message(CommandStart())
async def h_start(m: Message, command: CommandObject) -> None:
    if command.args:
        return await do_link(m, command.args.strip())
    if await get_link(m.chat.id):
        return await m.answer(f"Welcome back.\n\n{HELP}")
    await m.answer(
        f"<b>{esc(BRAND)}</b> — track positions and risk from Telegram.\n\n"
        f'1. Open the <a href="{esc(DASHBOARD)}">dashboard</a> and generate a link code\n'
        "2. Send it here: <code>/link CODE</code>\n\n"
        "Codes expire after 10 minutes."
    )


@router.message(Command("help"))
async def h_help(m: Message) -> None:
    await m.answer(HELP)


@router.message(Command("link"))
async def h_link(m: Message, command: CommandObject) -> None:
    if not command.args:
        return await m.answer("Usage: <code>/link CODE</code> — generate the code on your dashboard.")
    await do_link(m, command.args.strip())


@router.message(Command("positions"))
async def h_positions(m: Message) -> None:
    link = await need_link(m)
    if not link:
        return
    pos = await open_positions(link["user_id"])
    if not pos:
        return await m.answer("No open positions.")
    mids = await prices.get()
    shown = pos[:12]
    total = sum(upnl(p, mids[p["market"]]) for p in pos if p["market"] in mids)
    text = f"<b>Open positions ({len(pos)})</b>\n\n" + "\n\n".join(pos_block(p, mids.get(p["market"])) for p in shown)
    if len(pos) > len(shown):
        text += f"\n\n…and {len(pos) - len(shown)} more"
    text += f"\n\nTotal open PnL: <b>{usd(total, True)}</b>"
    await m.answer(text)


@router.message(Command("account", "challenge"))
async def h_account(m: Message) -> None:
    link = await need_link(m)
    if not link:
        return
    uid = link["user_id"]
    chs = await db.select(
        "challenges",
        {"select": CH_COLS, "user_id": f"eq.{uid}", "order": "created_at.desc", "limit": "6"},
    )
    if not chs:
        return await m.answer(f'No challenges yet — pick a plan on the <a href="{esc(DASHBOARD)}">dashboard</a>.')
    active = [c for c in chs if c["status"] in ACTIVE]
    shown = active or chs[:1]
    pos = await open_positions(uid)
    mids = await prices.get() if pos else {}
    by_ch: dict[str, list[dict]] = defaultdict(list)
    for p in pos:
        by_ch[p["challenge_id"]].append(p)
    blocks = [account_block(c, c["challenge_plans"], by_ch.get(c["id"], []), mids) for c in shown if c.get("challenge_plans")]
    await m.answer("\n\n".join(blocks) or "No challenge data.")


@router.message(Command("history"))
async def h_history(m: Message) -> None:
    link = await need_link(m)
    if not link:
        return
    rows = await db.select(
        "positions",
        {
            "select": POS_COLS,
            "user_id": f"eq.{link['user_id']}",
            "status": "in.(closed,liquidated)",
            "order": "closed_at.desc",
            "limit": "10",
        },
    )
    if not rows:
        return await m.answer("No closed trades yet.")
    lines = []
    for p in rows:
        pl = float(p.get("realized_pnl") or 0)
        tag = " (liquidated)" if p["status"] == "liquidated" else ""
        lines.append(
            f"{dot(pl)} <b>{esc(p['market'])}</b> {p['side'].upper()} ×{p['leverage']} "
            f"{price(p['entry_price'])} → {price(p['exit_price'])} · <b>{usd(pl, True)}</b>{tag}"
        )
    total = sum(float(p.get("realized_pnl") or 0) for p in rows)
    await m.answer("<b>Last closed trades</b>\n\n" + "\n".join(lines) + f"\n\nNet: <b>{usd(total, True)}</b>")


@router.message(Command("prices"))
async def h_prices(m: Message) -> None:
    mids = await prices.get()
    if not mids:
        return await m.answer("Price feed unavailable right now.")
    lines = [f"<b>{k}</b>  {price(mids[k])}" for k in ("BTC", "ETH", "SOL", "HYPE") if k in mids]
    await m.answer("\n".join(lines))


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
    if not await need_link(m):
        return
    kb = InlineKeyboardMarkup(
        inline_keyboard=[[InlineKeyboardButton(text="Yes, unlink", callback_data="uly"), InlineKeyboardButton(text="Cancel", callback_data="x")]]
    )
    await m.answer("Disconnect this chat from your account? Pending close requests will be cancelled.", reply_markup=kb)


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
        "Challenges: " + " · ".join(f"{STATUS_LABEL[s].lower()} {n}" for s, n in zip(statuses, per)),
        f"Payouts waiting: {payouts}",
        f"Open positions: {len(pos)}",
    ]
    for mk, d in sorted(expo.items()):
        lines.append(f"  {esc(mk)}  long {usd(d['long'])} / short {usd(d['short'])}")
    await m.answer("\n".join(lines))


# ---- closing

CONFIRM_ALL = InlineKeyboardMarkup(
    inline_keyboard=[[InlineKeyboardButton(text="Yes, close all", callback_data="cay"), InlineKeyboardButton(text="Cancel", callback_data="x")]]
)


@router.message(Command("close", "closeall"))
async def h_close(m: Message) -> None:
    link = await need_link(m)
    if not link:
        return
    if not link["can_close"]:
        return await m.answer("Closing from Telegram is turned off in your dashboard.")
    pos = await open_positions(link["user_id"])
    if not pos:
        return await m.answer("No open positions.")
    if (m.text or "").startswith("/closeall"):
        return await m.answer(f"Close <b>all {len(pos)}</b> open positions at market?", reply_markup=CONFIRM_ALL)
    mids = await prices.get()
    rows = []
    for p in pos[:20]:
        pl = upnl(p, mids[p["market"]]) if p["market"] in mids else None
        label = f"{p['market']} {p['side'].upper()} ×{p['leverage']}" + (f" · {usd(pl, True)}" if pl is not None else "")
        rows.append([InlineKeyboardButton(text=label, callback_data=f"c:{p['id']}")])
    rows.append([InlineKeyboardButton(text="Close ALL", callback_data="ca")])
    await m.answer("Which position do you want to close?", reply_markup=InlineKeyboardMarkup(inline_keyboard=rows))


@router.callback_query(F.data == "x")
async def cb_cancel(cb: CallbackQuery) -> None:
    await cb.answer()
    await cb.message.edit_text("Cancelled.")


@router.callback_query(F.data == "ca")
async def cb_close_all_ask(cb: CallbackQuery) -> None:
    await cb.answer()
    await cb.message.edit_text("Close <b>all</b> open positions at market?", reply_markup=CONFIRM_ALL)


@router.callback_query(F.data.startswith("c:"))
async def cb_close_ask(cb: CallbackQuery) -> None:
    await cb.answer()
    link = await get_link(cb.message.chat.id)
    if not link:
        return await cb.message.edit_text("This chat is not linked.")
    pid = cb.data[2:]
    rows = await db.select("positions", {"select": POS_COLS, "id": f"eq.{pid}", "user_id": f"eq.{link['user_id']}", "status": "eq.open"})
    if not rows:
        return await cb.message.edit_text("That position is already closed.")
    mids = await prices.get()
    kb = InlineKeyboardMarkup(
        inline_keyboard=[[InlineKeyboardButton(text="Yes, close", callback_data=f"cy:{pid}"), InlineKeyboardButton(text="Cancel", callback_data="x")]]
    )
    await cb.message.edit_text("Close this position at market?\n\n" + pos_block(rows[0], mids.get(rows[0]["market"])), reply_markup=kb)


@router.callback_query(F.data.startswith("cy:"))
async def cb_close_yes(cb: CallbackQuery) -> None:
    await cb.answer()
    await queue_close(cb, cb.data[3:])


@router.callback_query(F.data == "cay")
async def cb_close_all_yes(cb: CallbackQuery) -> None:
    await cb.answer()
    await queue_close(cb, None)


@router.callback_query(F.data == "uly")
async def cb_unlink_yes(cb: CallbackQuery) -> None:
    await cb.answer()
    res = await db.rpc("unlink", {"p_chat_id": cb.message.chat.id})
    await cb.message.edit_text("Unlinked. Use /link with a new code to reconnect." if res.get("ok") else "This chat wasn't linked.")


@dataclass
class Tracked:
    chat_id: int
    msg_id: Optional[int]
    t0: float
    pos_ids: list[str] = field(default_factory=list)


COMMANDS: dict[str, Tracked] = {}  # command_id -> where to report the result
SUPPRESS: dict[str, float] = {}  # position ids closed by the bot (result message covers them)


async def queue_close(cb: CallbackQuery, position_id: Optional[str]) -> None:
    chat_id = cb.message.chat.id
    link = await get_link(chat_id)
    if not link:
        return await cb.message.edit_text("This chat is not linked.")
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
        return await cb.message.edit_text(f"❌ {esc(res.get('message') or 'Could not queue the close.')}")
    COMMANDS[res["command_id"]] = Tracked(chat_id, cb.message.message_id, time.monotonic(), ids)
    await cb.message.edit_text("⏳ Already closing — waiting for the result…" if res.get("duplicate") else "⏳ Closing at market…")


@router.message(F.text & ~F.text.startswith("/"))
async def h_text(m: Message) -> None:
    text = (m.text or "").strip()
    if re.fullmatch(r"[A-Za-z0-9]{4}[- ]?[A-Za-z0-9]{4}", text) and not await get_link(m.chat.id):
        return await do_link(m, text)
    await m.answer("Try /help to see what I can do.")


async def on_error(event: ErrorEvent) -> bool:
    log.error("handler error: %r", event.exception, exc_info=event.exception)
    upd = event.update
    chat_id = None
    if upd.message:
        chat_id = upd.message.chat.id
    elif upd.callback_query and upd.callback_query.message:
        chat_id = upd.callback_query.message.chat.id
    if chat_id:
        await send(chat_id, "⚠️ Something went wrong on my side. Please try again in a moment.")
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


async def reply_to(t: Tracked, text: str) -> None:
    if t.msg_id:
        try:
            await bot.edit_message_text(text, chat_id=t.chat_id, message_id=t.msg_id)
            return
        except TelegramAPIError:
            pass
    await send(t.chat_id, text)


def done_text(result: dict) -> str:
    closed = result.get("closed") or []
    if not closed:
        return "Nothing to close — those positions were already closed."
    lines = []
    for c in closed[:12]:
        pl = float(c["realized_pnl"])
        lines.append(f"{dot(pl)} <b>{esc(c['market'])}</b> {c['side'].upper()} · exit {price(c['exit_price'])} · <b>{usd(pl, True)}</b>")
    total = float(result.get("total_pnl") or 0)
    head = f"✅ Closed {len(closed)} position{'s' if len(closed) != 1 else ''}"
    return head + "\n\n" + "\n".join(lines) + f"\n\nTotal realized: <b>{usd(total, True)}</b>"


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
            await reply_to(t, done_text(res))
        elif r and r["status"] == "failed":
            COMMANDS.pop(cid, None)
            for i in t.pos_ids:
                SUPPRESS.pop(i, None)
            await reply_to(t, f"❌ Couldn't close: {esc(r.get('error') or 'unknown error')}")
        elif time.monotonic() - t.t0 > 240:
            COMMANDS.pop(cid, None)
            for i in t.pos_ids:
                SUPPRESS.pop(i, None)
            await reply_to(t, "⏳ Still processing. Check /positions in a minute.")


async def recover_commands() -> None:
    rows = await db.select(
        "bot_commands",
        {"select": "id,chat_id", "status": "in.(pending,processing)", "created_at": f"gte.{iso(now_utc() - timedelta(minutes=10))}"},
    )
    for r in rows:
        COMMANDS.setdefault(r["id"], Tracked(r["chat_id"], None, time.monotonic()))


async def check_positions(by_user: dict[str, dict]) -> None:
    global OPEN
    since = iso(now_utc() - timedelta(minutes=15))
    rows = await db.select("positions", {"select": POS_COLS, "or": f"(status.eq.open,closed_at.gte.{since})"})
    OPEN = [p for p in rows if p["status"] == "open"]
    for pid in [k for k, t in SUPPRESS.items() if time.time() - t > 900]:
        SUPPRESS.pop(pid, None)
    for old, p in changes("positions", rows, lambda r: r["status"]):
        link = by_user.get(p["user_id"])
        if not link or not link["notify"]:
            continue
        if p["status"] == "open":
            if old is None:
                await send(
                    link["chat_id"],
                    f"📈 Opened <b>{esc(p['market'])}</b> {p['side'].upper()} ×{p['leverage']} · {usd(p['size_usd'])} @ {price(p['entry_price'])}",
                )
        elif old in (None, "open") and p["id"] not in SUPPRESS:
            pl = float(p.get("realized_pnl") or 0)
            title = "💥 LIQUIDATED" if p["status"] == "liquidated" else f"{dot(pl)} Closed"
            await send(
                link["chat_id"],
                f"{title}: <b>{esc(p['market'])}</b> {p['side'].upper()} ×{p['leverage']}\n"
                f"{price(p['entry_price'])} → {price(p['exit_price'])} · realized <b>{usd(pl, True)}</b>",
            )


async def challenge_event(old: Optional[tuple], ch: dict, by_user: dict[str, dict]) -> None:
    plan = ch.get("challenge_plans") or {}
    size = usd(plan["size_usd"]) if plan.get("size_usd") is not None else "your"
    st = ch["status"]
    msg: Optional[str] = None
    if st == "phase1" and (old is None or old[0] == "pending_payment"):
        msg = f"✅ Your {size} challenge is live. Phase 1 has started."
        await alert_admins(f"💰 New challenge: {size} · {await username(ch['user_id'])}")
    elif st == "phase2":
        msg = f"🎉 <b>Phase 1 passed!</b> Phase 2 has started — balance reset to {usd(ch['starting_balance'])}."
    elif st == "funded":
        msg = "🏆 <b>You're funded!</b> Congratulations — you passed both phases."
    elif st == "failed":
        msg = f"❌ <b>Challenge failed</b>\n{esc(ch.get('fail_reason') or 'Rules breached')}"
    link = by_user.get(ch["user_id"])
    if msg and link and link["notify"]:
        await send(link["chat_id"], msg)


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
        checks = (
            ("daily", m["dl_used"], "Daily loss", m["dl_pct"], plan["max_daily_loss_pct"]),
            ("dd", m["dd_used"], "Drawdown", m["dd_pct"], plan["max_drawdown_pct"]),
        )
        for kind, used, label, pct, lim in checks:
            key = (ch["id"], kind)
            if used >= WARN_AT:
                if key not in WARNED:
                    WARNED[key] = True
                    await send(
                        link["chat_id"],
                        f"⚠️ <b>{label} at {used * 100:.0f}% of your limit</b>\n"
                        f"{pct:.2f}% of {float(lim):g}% allowed · equity {usd(m['equity'])}",
                    )
            elif used < WARN_AT - 0.15:
                WARNED.pop(key, None)  # re-arm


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
        log.info("Supabase 'bot' schema is reachable")
    except DBError as e:
        log.error(
            "Cannot call the 'bot' schema (%s). In Supabase go to Settings -> API -> Exposed schemas and add 'bot', "
            "or linking and closing will fail.",
            e,
        )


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
            BotCommand(command="positions", description="Open positions with live PnL"),
            BotCommand(command="account", description="Challenge status and risk limits"),
            BotCommand(command="history", description="Last closed trades"),
            BotCommand(command="prices", description="Live market prices"),
            BotCommand(command="close", description="Close a position"),
            BotCommand(command="closeall", description="Close all positions"),
            BotCommand(command="notify", description="Alerts on/off"),
            BotCommand(command="unlink", description="Disconnect this chat"),
            BotCommand(command="help", description="Show commands"),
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
