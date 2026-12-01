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


def bar(frac: float, n: int = 10) -> str:
    k = round(max(0.0, min(1.0, frac)) * n)
    return "▰" * k + "▱" * (n - k)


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
        return head + "\nWaiting for payment confirmation."
    if st == "failed":
        return head + f"\n{esc(ch.get('fail_reason') or 'Rules breached')}"
    m = metrics(ch, plan, pos, mids)
    used = sum(float(p["margin"]) for p in pos)
    lines = [
        head,
        f"Equity <b>{usd(m['equity'])}</b> · balance {usd(ch['balance'])} · open PnL {usd(m['upnl'], True)}",
        f"Margin used {usd(used)} · available {usd(max(0.0, m['equity'] - used))}",
    ]
    if is_eval(ch, plan) and stats is not None:
        req = float(plan["win_rate_required_pct"])
        mind = int(plan.get("min_trading_days") or 0)
        lines.append(f"Win rate {bar(stats['win_rate'] / req if req else 0)} {stats['win_rate']:.0f}% / {req:g}% ({stats['wins']}/{stats['trades']} trades)")
        if mind:
            lines.append(f"Days     {bar(stats['days'] / mind)} {stats['days']} / {mind} trading days")
        if stats["ends"]:
            lines.append(f"Time left {left(stats['ends'])}")
        lines.append("<i>Pass: win rate + trading days reached, with no open positions.</i>")
    else:
        target = plan.get("phase1_target_pct") if ch["phase"] == 1 else plan.get("phase2_target_pct") if ch["phase"] == 2 else None
        if target:
            start = float(ch["starting_balance"])
            gain = (float(ch["balance"]) - start) / start * 100
            lines.append(f"Target  {bar(gain / float(target))} {gain:.1f}% of {float(target):g}%")
            if gain >= float(target) and pos:
                lines.append("↳ Target reached — close open positions to advance.")
    if m["has_daily"]:
        lines.append(f"Daily   {bar(m['dl_used'])} {m['dl_pct']:.2f}% of {float(plan['max_daily_loss_pct']):g}%")
    lines.append(f"Drawdn  {bar(m['dd_used'])} {m['dd_pct']:.2f}% of {float(plan['max_drawdown_pct']):g}%")
    extra = []
    if plan.get("max_positions"):
        extra.append(f"max {plan['max_positions']} positions")
    if plan.get("max_leverage"):
        extra.append(f"max ×{plan['max_leverage']}")
    if extra:
        lines.append("<i>" + " · ".join(extra) + "</i>")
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
POS_COLS = "id,user_id,challenge_id,market,side,size_usd,leverage,margin,entry_price,exit_price,qty,realized_pnl,status,opened_at,closed_at"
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
    f"<b>{esc(BRAND)} bot</b>\n\n"
    "Everything is on the buttons — tap <b>Open trade</b> to enter a position, <b>Positions</b> to manage or close, "
    "<b>Account</b> for your evaluation and risk limits.\n\n"
    "Commands: /home /trade /positions /account /history /prices /close /closeall /settings /unlink\n"
    "Alerts: position opened / closed / liquidated, challenge status changes, risk warnings, payouts."
)


def link_prompt() -> str:
    return (
        f'Link your account first: generate a code on the <a href="{esc(DASHBOARD)}">dashboard</a>, '
        "then send <code>/link CODE</code>."
    )


def home_text(s: dict, name: str) -> str:
    head = f"<b>{esc(BRAND)}</b> · hi {esc(name)}"
    ch, plan = s["ch"], s["plan"]
    if not ch or not plan:
        return head + f'\n\nNo challenge yet — start one on the <a href="{esc(DASHBOARD)}">dashboard</a>.'
    lines = [head, "", f"<b>{esc(plan_title(plan))}</b> — {label(ch, plan)}"]
    if ch["status"] in ACTIVE:
        m = s["m"]
        lines.append(f"Equity <b>{usd(m['equity'])}</b> · available {usd(s['available'])}")
        lines.append(f"Open PnL <b>{usd(m['upnl'], True)}</b> · {len(s['chpos'])} open position{'s' if len(s['chpos']) != 1 else ''}")
        st = s.get("stats")
        if st is not None:
            req = float(plan["win_rate_required_pct"])
            lines.append(f"Win rate {st['win_rate']:.0f}% / {req:g}% · {st['trades']} trades · {st['days']}/{int(plan.get('min_trading_days') or 0)} days · {left(st['ends'])} left")
        if m["stale"]:
            lines.append("<i>Prices unavailable — PnL is partial.</i>")
    elif ch["status"] == "failed":
        lines.append(esc(ch.get("fail_reason") or "Rules breached"))
    lines.append("\nTap Refresh to update prices.")
    return "\n".join(lines)


HOME_KB = kb(
    [btn("➕ Open trade", "o")],
    [btn("📊 Positions", "p"), btn("🏦 Account", "a")],
    [btn("📜 History", "hi"), btn("💹 Prices", "pr")],
    [btn("❌ Close all", "ca"), btn("⚙️ Settings", "s")],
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
        return await show(t, "No open positions.", kb([btn("➕ Open trade", "o")], [HOME_BTN, btn("🔄 Refresh", "p")]))
    shown = pos[:10]
    total = sum(upnl(p, mids[p["market"]]) for p in pos if p["market"] in mids)
    text = f"<b>Open positions ({len(pos)})</b> · PnL <b>{usd(total, True)}</b>\n\n" + "\n\n".join(pos_block(p, mids.get(p["market"])) for p in shown)
    if len(pos) > len(shown):
        text += f"\n\n…and {len(pos) - len(shown)} more"
    rows = []
    for p in shown:
        pl = upnl(p, mids[p["market"]]) if p["market"] in mids else None
        tag = f" · {usd(pl, True)}" if pl is not None else ""
        rows.append([btn(f"{p['market']} {p['side'].upper()} ×{p['leverage']}{tag}", f"pd:{p['id']}")])
    rows.append([btn("❌ Close all", "ca"), btn("🔄 Refresh", "p")])
    rows.append([btn("➕ Open trade", "o"), HOME_BTN])
    await show(t, text, kb(*rows))


async def screen_position(t: Target, link: dict, pid: str) -> None:
    rows = await db.select("positions", {"select": POS_COLS, "id": f"eq.{pid}", "user_id": f"eq.{link['user_id']}"})
    if not rows or rows[0]["status"] != "open":
        return await show(t, "That position is no longer open.", kb([btn("📊 Positions", "p"), HOME_BTN]))
    mids = await prices.get()
    p = rows[0]
    await show(
        t,
        pos_block(p, mids.get(p["market"])),
        kb([btn("❌ Close position", f"c:{pid}")], [btn("🔄 Refresh", f"pd:{pid}"), btn("⬅ Positions", "p")]),
    )


async def screen_account(t: Target, link: dict) -> None:
    s = await snapshot(link)
    if not s["chs"]:
        return await show(t, f'No challenges yet — pick a plan on the <a href="{esc(DASHBOARD)}">dashboard</a>.', kb([HOME_BTN]))
    ch, plan = s["ch"], s["plan"]
    text = account_block(ch, plan, s["chpos"], s["mids"], s.get("stats")) if plan and "chpos" in s else "No challenge data."
    await show(t, text, kb([btn("🔄 Refresh", "a"), HOME_BTN]))


async def screen_history(t: Target, link: dict) -> None:
    rows = await db.select(
        "positions",
        {"select": POS_COLS, "user_id": f"eq.{link['user_id']}", "status": "in.(closed,liquidated)", "order": "closed_at.desc", "limit": "10"},
    )
    if not rows:
        return await show(t, "No closed trades yet.", kb([HOME_BTN]))
    lines = []
    for p in rows:
        pl = float(p.get("realized_pnl") or 0)
        tag = " (liquidated)" if p["status"] == "liquidated" else ""
        lines.append(
            f"{dot(pl)} <b>{esc(p['market'])}</b> {p['side'].upper()} ×{p['leverage']} "
            f"{price(p['entry_price'])} → {price(p['exit_price'])} · <b>{usd(pl, True)}</b>{tag}"
        )
    total = sum(float(p.get("realized_pnl") or 0) for p in rows)
    await show(t, "<b>Last closed trades</b>\n\n" + "\n".join(lines) + f"\n\nNet: <b>{usd(total, True)}</b>", kb([btn("🔄 Refresh", "hi"), HOME_BTN]))


async def screen_prices(t: Target) -> None:
    mids = await prices.get()
    if not mids:
        return await show(t, "Price feed unavailable right now.", kb([btn("🔄 Retry", "pr"), HOME_BTN]))
    lines = [f"<b>{k}</b>  {price(mids[k])}" for k in MAJORS if k in mids]
    await show(t, "<b>Prices</b> (Hyperliquid mid)\n\n" + "\n".join(lines), kb([btn("➕ Open trade", "o")], [btn("🔄 Refresh", "pr"), HOME_BTN]))


async def screen_settings(t: Target, link: dict) -> None:
    on = lambda b: "allowed" if b else "blocked"  # noqa: E731
    text = (
        "<b>Settings</b>\n\n"
        f"Alerts: <b>{'ON' if link['notify'] else 'OFF'}</b>\n"
        f"Closing from Telegram: {on(link['can_close'])}\n"
        f"Opening from Telegram: {on(link['can_trade'])}"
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
    slots = f" · {len(s['chpos'])}/{maxp} positions" if maxp else ""
    text = (
        f"<b>Open a trade</b>\nAvailable margin <b>{usd(s['available'])}</b>{slots} · max ×{max_lev(plan)}\n\nPick a market:"
    )
    rows = [[btn(m, f"om:{m}") for m in MAJORS], [btn("Other ticker…", "ot")], [HOME_BTN]]
    await show(t, text, kb(*rows))


def resolve_market(mids: dict[str, float], raw: str) -> Optional[str]:
    raw = raw.strip().lstrip("$").lower()
    return next((k for k in mids if k.lower() == raw), None)


async def screen_side(t: Target, market: str) -> None:
    mids = await prices.get()
    px = f" · {price(mids[market])}" if market in mids else ""
    await show(
        t,
        f"<b>{esc(market)}</b>{px}\nLong or short?",
        kb([btn("🟢 Long", f"os:{market}:L"), btn("🔴 Short", f"os:{market}:S")], [btn("⬅ Markets", "o")]),
    )


async def screen_leverage(t: Target, link: dict, market: str, side: str) -> None:
    s = await snapshot(link)
    plan = s["plan"]
    opts = lev_options(plan)
    rows = [[btn(f"×{x}", f"ol:{market}:{side}:{x}") for x in opts[i : i + 4]] for i in range(0, len(opts), 4)]
    rows.append([btn("⬅ Back", f"om:{market}")])
    word = "LONG" if side == "L" else "SHORT"
    await show(t, f"<b>{word} {esc(market)}</b>\nChoose leverage (max ×{max_lev(plan)}):", kb(*rows))


async def screen_size(t: Target, link: dict, market: str, side: str, lev: int) -> None:
    s = await snapshot(link)
    maxn = s["available"] * lev
    word = "LONG" if side == "L" else "SHORT"
    if maxn < 10:
        return await show(t, f"Not enough margin for the $10 minimum at ×{lev}.", kb([btn("⬅ Back", f"os:{market}:{side}"), HOME_BTN]))
    opts = [(25, 25), (50, 50), (75, 75), (98, 100)]
    row = []
    for pct, shown in opts:
        sz = int(maxn * pct / 100)
        if sz >= 10:
            row.append(btn(f"{'Max' if shown == 100 else str(shown) + '%'} · ${sz:,}", f"oz:{market}:{side}:{lev}:{sz}"))
    rows = [row[i : i + 2] for i in range(0, len(row), 2)]
    rows.append([btn("✏️ Custom amount", f"oc:{market}:{side}:{lev}")])
    rows.append([btn("⬅ Back", f"os:{market}:{side}")])
    await show(
        t,
        f"<b>{word} {esc(market)} ×{lev}</b>\nAvailable margin {usd(s['available'])} → max size <b>{usd(maxn)}</b>\n\nChoose position size:",
        kb(*rows),
    )


async def screen_confirm(t: Target, market: str, side: str, lev: int, size: int) -> None:
    mids = await prices.get()
    word = "LONG" if side == "L" else "SHORT"
    px = f" · est. entry {price(mids[market])}" if market in mids else ""
    text = (
        f"<b>Confirm trade</b>\n\n{'🟢' if side == 'L' else '🔴'} <b>{word} {esc(market)}</b> ×{lev}\n"
        f"Size {usd(size)} · margin {usd(size / lev)}{px}\n\nExecutes at market."
    )
    await show(t, text, kb([btn("✅ Confirm", f"oy:{market}:{side}:{lev}:{size}")], [btn("✖ Cancel", "o")]))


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


async def queue_open(cb: CallbackQuery, market: str, side: str, lev: int, size: int) -> None:
    chat_id = cb.message.chat.id
    res = await db.rpc(
        "request_open",
        {"p_chat_id": chat_id, "p_market": market, "p_side": "long" if side == "L" else "short", "p_size_usd": size, "p_leverage": lev},
    )
    if not res.get("ok"):
        return await show(cb, f"❌ {esc(res.get('message') or 'Could not place the order.')}", kb([btn("➕ Try again", "o"), HOME_BTN]))
    COMMANDS[res["command_id"]] = Tracked(chat_id, cb.message.message_id, time.monotonic(), [], "open")
    await show(cb, "⏳ Placing order at market…")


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
        f"<b>{esc(BRAND)}</b> — trade, track and manage your challenge from Telegram.\n\n"
        f'1. Open the <a href="{esc(DASHBOARD)}">dashboard</a> and generate a link code\n'
        "2. Send it here: <code>/link CODE</code>\n\nCodes expire after 10 minutes.",
        reply_markup=kb([url_btn("🌐 Open " + BRAND)]),
    )


@router.message(Command("help"))
async def h_help(m: Message) -> None:
    await m.answer(HELP, reply_markup=kb([HOME_BTN]))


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
    await cb.answer("Updated" if act in ("h", "p", "a", "hi", "pr") else None)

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
    # ---- opening
    elif act == "o":
        PENDING.pop(cb.message.chat.id, None)
        await screen_markets(cb, link)
    elif act == "ot":
        PENDING[cb.message.chat.id] = ("ticker", time.time())
        await show(cb, "Send the ticker you want to trade (e.g. <code>DOGE</code>).", kb([btn("✖ Cancel", "o")]))
    elif act == "om":
        await screen_side(cb, parts[1])
    elif act == "os":
        await screen_leverage(cb, link, parts[1], parts[2])
    elif act == "ol":
        await screen_size(cb, link, parts[1], parts[2], int(parts[3]))
    elif act == "oc":
        PENDING[cb.message.chat.id] = ("size", parts[1], parts[2], int(parts[3]), time.time())
        await show(cb, "Send the position size in USD (e.g. <code>250</code>). Minimum $10.", kb([btn("✖ Cancel", "o")]))
    elif act == "oz":
        await screen_confirm(cb, parts[1], parts[2], int(parts[3]), int(parts[4]))
    elif act == "oy":
        if not link["can_trade"]:
            return await show(cb, "Opening positions from Telegram is turned off for your account.", kb([HOME_BTN]))
        await queue_open(cb, parts[1], parts[2], int(parts[3]), int(parts[4]))


@router.message(F.text & ~F.text.startswith("/"))
async def h_text(m: Message) -> None:
    text = (m.text or "").strip()
    pend = PENDING.get(m.chat.id)
    if pend and time.time() - pend[-1] < 300:
        PENDING.pop(m.chat.id, None)
        link = await get_link(m.chat.id)
        if not link:
            return await m.answer(link_prompt())
        if pend[0] == "ticker":
            market = resolve_market(await prices.get(), text)
            if not market:
                return await m.answer("Unknown market. Try the exact ticker, e.g. <code>DOGE</code>.", reply_markup=kb([btn("⬅ Markets", "o")]))
            return await screen_side(m, market)
        if pend[0] == "size":
            _, market, side, lev, _ = pend
            try:
                size = int(float(text.replace("$", "").replace(",", "")))
            except ValueError:
                return await m.answer("Send a number, e.g. <code>250</code>.", reply_markup=kb([btn("⬅ Back", f"ol:{market}:{side}:{lev}")]))
            s = await snapshot(link)
            maxn = int(s["available"] * lev) if s.get("plan") else 0
            if size < 10 or size > maxn:
                return await m.answer(
                    f"Size must be between $10 and {usd(maxn)} at ×{lev}.", reply_markup=kb([btn("⬅ Back", f"ol:{market}:{side}:{lev}")])
                )
            return await screen_confirm(m, market, side, lev, size)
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
            f"✅ <b>Opened {op['side'].upper()} {esc(op['market'])} ×{op['leverage']}</b>\n"
            f"Size {usd(op['size_usd'])} · margin {usd(op['margin'])} · entry {price(op['entry_price'])}"
        )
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
            if res.get("opened"):
                SUPPRESS[res["opened"]["position_id"]] = time.time()
            await reply_to(t, done_text(res), DONE_KB)
        elif r and r["status"] == "failed":
            COMMANDS.pop(cid, None)
            for i in t.pos_ids:
                SUPPRESS.pop(i, None)
            verb = "place the order" if t.kind == "open" else "close"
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
        COMMANDS.setdefault(r["id"], Tracked(r["chat_id"], None, time.monotonic(), [], r.get("kind") or "close"))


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
                    f"📈 Opened <b>{esc(p['market'])}</b> {p['side'].upper()} ×{p['leverage']} · {usd(p['size_usd'])} @ {price(p['entry_price'])}",
                    reply_markup=kb([btn("📊 Positions", "p")]),
                )
        elif old in (None, "open") and p["id"] not in SUPPRESS:
            pl = float(p.get("realized_pnl") or 0)
            title = "💥 LIQUIDATED" if p["status"] == "liquidated" else f"{dot(pl)} Closed"
            await send(
                link["chat_id"],
                f"{title}: <b>{esc(p['market'])}</b> {p['side'].upper()} ×{p['leverage']}\n"
                f"{price(p['entry_price'])} → {price(p['exit_price'])} · realized <b>{usd(pl, True)}</b>",
                reply_markup=kb([btn("🏦 Account", "a")]),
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
                        f"⚠️ <b>{lbl} at {used * 100:.0f}% of your limit</b>\n{pct:.2f}% of {float(lim):g}% allowed · equity {usd(m['equity'])}",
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
            BotCommand(command="positions", description="Open positions / close"),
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
