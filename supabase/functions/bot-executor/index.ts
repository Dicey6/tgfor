import "jsr:@supabase/functions-js/edge-runtime.d.ts";
import { createClient } from "npm:@supabase/supabase-js@2.45.4";

// Drains queued Telegram-bot commands (open / close / close_all / set_tpsl / cancel_order) and, on every run,
// monitors challenges that have open positions or resting limit orders (TP/SL, limit fills, liquidation, drawdown),
// so those rules fire even when nobody has the website open. Takes no user input: it only processes rows queued
// through the bot.request_* functions. Called by a DB trigger + a 1-minute cron sweep.
// Trading rules mirror the `trade` edge function (v4).
const admin = createClient(Deno.env.get("SUPABASE_URL")!, Deno.env.get("SUPABASE_SERVICE_ROLE_KEY")!, { auth: { persistSession: false } });
const ACTIVE = ["phase1", "phase2", "funded"];
const MAINT = 0.005;
const MAX_ORDERS = 10;
const HL = "https://api.hyperliquid.xyz/info";
const json = (b: unknown, s = 200) => new Response(JSON.stringify(b), { status: s, headers: { "Content-Type": "application/json" } });
const post = (body: unknown) => fetch(HL, { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(body) });
class UserErr extends Error {}

type Mids = Record<string, number>;

let metaCache: { t: number; v: Record<string, { maxLev: number }> } | null = null;
async function perps() {
  if (metaCache && Date.now() - metaCache.t < 600000) return metaCache.v;
  const r = await post({ type: "meta" });
  if (!r.ok) { if (metaCache) return metaCache.v; throw new Error("Price feed unavailable"); }
  const j = await r.json();
  const v: Record<string, { maxLev: number }> = {};
  for (const u of j.universe || []) if (!u.isDelisted) v[u.name] = { maxLev: Number(u.maxLeverage) || 1 };
  metaCache = { t: Date.now(), v };
  return v;
}

async function mids(): Promise<Mids> {
  const [r, pf] = await Promise.all([post({ type: "allMids" }), perps()]);
  if (!r.ok) throw new Error("Price feed unavailable");
  const raw = await r.json();
  const m: Mids = {};
  for (const k of Object.keys(pf)) { const v = parseFloat(raw[k]); if (isFinite(v)) m[k] = v; }
  if (!Object.keys(m).length) throw new Error("Price feed unavailable");
  return m;
}

const pnl = (p: any, px: number) => (px - Number(p.entry_price)) * Number(p.qty) * (p.side === "long" ? 1 : -1);
const mark = (m: Mids, p: any) => m[p.market] ?? Number(p.entry_price);
const num = (v: unknown): number | null => { if (v === null || v === undefined || v === "") return null; const n = Number(v); if (!isFinite(n) || n <= 0) throw new UserErr("Prices must be positive numbers"); return n; };

async function load(chId: string, uid: string) {
  const { data: ch } = await admin.from("challenges").select("*").eq("id", chId).eq("user_id", uid).maybeSingle();
  if (!ch) throw new UserErr("Challenge not found");
  const { data: plan } = await admin.from("challenge_plans").select("*").eq("id", ch.plan_id).single();
  const { data: pos } = await admin.from("positions").select("*").eq("challenge_id", chId).eq("status", "open");
  return { ch, plan, pos: pos || [] };
}

async function history(chId: string) {
  const { data } = await admin.from("positions")
    .select("id,market,side,size_usd,leverage,entry_price,exit_price,realized_pnl,status,opened_at,closed_at")
    .eq("challenge_id", chId).neq("status", "open").order("closed_at", { ascending: true }).limit(500);
  return data || [];
}

// Win rate counts closed trades only; liquidations count as losses.
function statsOf(h: any[], ch: any, plan: any) {
  const wins = h.filter((p) => p.status === "closed" && Number(p.realized_pnl) > 0).length;
  const days = new Set(h.map((p) => String(p.closed_at).slice(0, 10))).size;
  const ends = plan.eval_days ? Date.parse(ch.started_at || ch.created_at) + plan.eval_days * 864e5 : null;
  return { trades: h.length, wins, win_rate: h.length ? (wins / h.length) * 100 : 0, trading_days: days, ends_at: ends ? new Date(ends).toISOString() : null };
}

// Atomic: only the caller that flips status open->closed books the PnL (safe against a double close from the site).
async function closePos(ch: any, p: any, px: number, status: "closed" | "liquidated") {
  const r = pnl(p, px);
  const { data } = await admin.from("positions").update({ status, exit_price: px, realized_pnl: r, closed_at: new Date().toISOString() }).eq("id", p.id).eq("status", "open").select("id");
  if (!data?.length) return null;
  await admin.from("orders").insert({ user_id: p.user_id, challenge_id: ch.id, market: p.market, side: p.side === "long" ? "short" : "long", order_type: "market", size_usd: p.size_usd, leverage: p.leverage, fill_price: px, status: "filled" });
  ch.balance = Number(ch.balance) + r;
  return r;
}

function acct(ch: any, pos: any[], m: Mids) {
  const upnl = pos.reduce((s, p) => s + pnl(p, mark(m, p)), 0);
  const used = pos.reduce((s, p) => s + Number(p.margin), 0);
  const equity = Number(ch.balance) + upnl;
  return { equity, used, available: Math.max(0, equity - used) };
}

function checkTpSl(side: string, px: number, tp: number | null, sl: number | null) {
  if (tp != null && (side === "long" ? tp <= px : tp >= px)) throw new UserErr("Take profit is on the wrong side of the price");
  if (sl != null && (side === "long" ? sl >= px : sl <= px)) throw new UserErr("Stop loss is on the wrong side of the price");
}

// Opens a position after checking the plan's rules (max positions, leverage cap, margin).
async function openPosition(ch: any, plan: any, pos: any[], m: Mids, o: { market: string; side: string; size: number; lev: number; px: number; tp: number | null; sl: number | null }) {
  const pf = await perps();
  if (!pf[o.market]) throw new UserErr("Unknown or unavailable market");
  if (plan.max_positions && pos.length >= Number(plan.max_positions)) throw new UserErr(`Max ${plan.max_positions} open positions`);
  const maxLev = Math.min(Number(plan.max_leverage), pf[o.market].maxLev);
  if (!(o.lev >= 1 && o.lev <= maxLev)) throw new UserErr(`Leverage must be 1 to ${maxLev}x`);
  const margin = o.size / o.lev;
  if (margin > acct(ch, pos, m).available + 1e-9) throw new UserErr("Not enough available margin");
  checkTpSl(o.side, o.px, o.tp, o.sl);
  const { data, error } = await admin.from("positions").insert({
    user_id: ch.user_id, challenge_id: ch.id, market: o.market, side: o.side, size_usd: o.size, leverage: o.lev, margin,
    entry_price: o.px, qty: o.size / o.px, tp_price: o.tp, sl_price: o.sl,
  }).select("*").single();
  if (error) throw error;
  pos.push(data);
  return data;
}

// Fills resting limit orders whose price has been reached. The order is claimed first (open -> filled), so two
// concurrent runs can't fill it twice; if the position can't be opened the order is marked rejected.
async function fillLimits(ch: any, plan: any, pos: any[], m: Mids) {
  const { data: os } = await admin.from("orders").select("*").eq("challenge_id", ch.id).eq("status", "open").eq("order_type", "limit");
  for (const o of os || []) {
    const px = m[o.market]; if (px == null) continue;
    const lp = Number(o.limit_price);
    if (!(o.side === "long" ? px <= lp : px >= lp)) continue;
    const { data: claimed } = await admin.from("orders").update({ status: "filled", fill_price: lp }).eq("id", o.id).eq("status", "open").select("id");
    if (!claimed?.length) continue;
    try {
      await openPosition(ch, plan, pos, m, { market: o.market, side: o.side, size: Number(o.size_usd), lev: Number(o.leverage), px: lp, tp: o.tp_price != null ? Number(o.tp_price) : null, sl: o.sl_price != null ? Number(o.sl_price) : null });
    } catch { await admin.from("orders").update({ status: "rejected", fill_price: null }).eq("id", o.id); }
  }
}

// Enforces TP/SL, liquidation, drawdown, daily loss (if the plan has one) and the evaluation: win rate, trading days and time limit.
async function evaluate(ch: any, plan: any, pos: any[], m: Mids) {
  if (!ACTIVE.includes(ch.status)) return pos;
  for (const p of [...pos]) {
    const mk = mark(m, p), long = p.side === "long";
    const tp = p.tp_price != null && (long ? mk >= Number(p.tp_price) : mk <= Number(p.tp_price));
    const sl = p.sl_price != null && (long ? mk <= Number(p.sl_price) : mk >= Number(p.sl_price));
    if (tp || sl) { await closePos(ch, p, mk, "closed"); pos.splice(pos.indexOf(p), 1); }
  }
  const today = new Date().toISOString().slice(0, 10);
  const start = Number(ch.starting_balance);
  let equity = Number(ch.balance) + pos.reduce((s, p) => s + pnl(p, mark(m, p)), 0);
  if (ch.day_started_on !== today) { ch.day_started_on = today; ch.day_start_equity = equity; }

  const maint = pos.reduce((s, p) => s + Number(p.size_usd) * MAINT, 0);
  if (pos.length && equity <= maint) {
    for (const p of pos) await closePos(ch, p, mark(m, p), "liquidated");
    pos = []; equity = Number(ch.balance);
  }
  let fail: string | null = null;
  if (equity <= start * (1 - Number(plan.max_drawdown_pct) / 100)) fail = "Max drawdown reached";
  else if (plan.max_daily_loss_pct != null && Number(ch.day_start_equity) - equity >= start * Number(plan.max_daily_loss_pct) / 100) fail = "Daily loss limit reached";

  const evalMode = plan.win_rate_required_pct != null && ch.phase === 1;
  if (!fail && evalMode) {
    const st = statsOf(await history(ch.id), ch, plan);
    const passed = !pos.length && st.trades > 0 && st.trading_days >= Number(plan.min_trading_days || 0) && st.win_rate >= Number(plan.win_rate_required_pct);
    if (passed) { ch.phase = 3; ch.status = "funded"; ch.balance = start; ch.day_start_equity = start; equity = start; }
    else if (st.ends_at && Date.now() > Date.parse(st.ends_at)) fail = "Evaluation period ended";
  }

  if (fail) {
    for (const p of pos) await closePos(ch, p, mark(m, p), "closed");
    pos = []; ch.status = "failed"; ch.fail_reason = fail; ch.ended_at = new Date().toISOString();
    await admin.from("orders").update({ status: "cancelled" }).eq("challenge_id", ch.id).eq("status", "open");
  } else if (!evalMode && !pos.length) {
    const target = ch.phase === 1 ? plan.phase1_target_pct : ch.phase === 2 ? plan.phase2_target_pct : null;
    if (target != null && Number(ch.balance) >= start * (1 + Number(target) / 100)) {
      if (ch.phase === 1) { ch.phase = 2; ch.status = "phase2"; } else { ch.phase = 3; ch.status = "funded"; }
      ch.balance = start; ch.day_start_equity = start; equity = start;
    }
  }
  ch.high_water_mark = Math.max(Number(ch.high_water_mark), equity);
  await admin.from("challenges").update({
    balance: ch.balance, status: ch.status, phase: ch.phase, fail_reason: ch.fail_reason ?? null, ended_at: ch.ended_at ?? null,
    day_started_on: ch.day_started_on, day_start_equity: ch.day_start_equity, high_water_mark: ch.high_water_mark,
  }).eq("id", ch.id);
  return pos;
}

// Same refresh the site does on every sync: fill limits, then enforce TP/SL and the plan's rules.
async function refresh(chId: string, uid: string, m: Mids) {
  const { ch, plan, pos } = await load(chId, uid);
  if (ACTIVE.includes(ch.status)) await fillLimits(ch, plan, pos, m);
  await evaluate(ch, plan, pos, m);
}

async function closeForChallenge(chId: string, uid: string, only: string | null, m: Mids, out: any[]) {
  const { ch, plan, pos } = await load(chId, uid);
  let rest = pos;
  for (const p of pos.filter((x: any) => !only || x.id === only)) {
    const r = await closePos(ch, p, mark(m, p), "closed");
    if (r !== null) out.push({ position_id: p.id, market: p.market, side: p.side, entry_price: Number(p.entry_price), exit_price: mark(m, p), realized_pnl: r });
    rest = rest.filter((x: any) => x.id !== p.id);
  }
  await admin.from("challenges").update({ balance: ch.balance }).eq("id", ch.id);
  await evaluate(ch, plan, rest, m);
}

async function openCmd(c: any, m: Mids) {
  const prm = c.params || {};
  const pf = await perps();
  const market = Object.keys(pf).find((k) => k.toLowerCase() === String(prm.market || "").toLowerCase());
  const side = String(prm.side || "");
  const size = Number(prm.size_usd), lev = Math.floor(Number(prm.leverage));
  const lp = num(prm.limit_price), tp = num(prm.tp), sl = num(prm.sl);
  if (!market || m[market] == null) throw new UserErr("Unknown or unavailable market");
  if (side !== "long" && side !== "short") throw new UserErr("Bad side");
  if (!isFinite(size) || size < 10) throw new UserErr("Minimum order value is $10");

  const { data: c0 } = await admin.from("challenges").select("id").eq("user_id", c.user_id).in("status", ACTIVE).order("created_at", { ascending: false }).limit(1).maybeSingle();
  if (!c0) throw new UserErr("You have no active challenge");
  await refresh(c0.id, c.user_id, m); // same refresh the site does before opening
  const { ch, plan, pos } = await load(c0.id, c.user_id);
  if (!ACTIVE.includes(ch.status)) throw new UserErr(ch.status === "failed" ? `Challenge failed: ${ch.fail_reason || "rules breached"}` : "This challenge is not active");
  const px = m[market];
  const resting = lp != null && (side === "long" ? lp < px : lp > px);

  if (resting) {
    const maxLev = Math.min(Number(plan.max_leverage), pf[market].maxLev);
    if (!(lev >= 1 && lev <= maxLev)) throw new UserErr(`Leverage must be 1 to ${maxLev}x`);
    checkTpSl(side, lp!, tp, sl);
    const { count } = await admin.from("orders").select("id", { count: "exact", head: true }).eq("challenge_id", ch.id).eq("status", "open");
    if ((count || 0) >= MAX_ORDERS) throw new UserErr(`Max ${MAX_ORDERS} open orders`);
    const { data: o, error } = await admin.from("orders").insert({ user_id: c.user_id, challenge_id: ch.id, market, side, order_type: "limit", size_usd: size, leverage: lev, limit_price: lp, tp_price: tp, sl_price: sl, status: "open" }).select("id").single();
    if (error) throw error;
    return { resting: { order_id: o.id, market, side, size_usd: size, leverage: lev, limit_price: lp, tp, sl } };
  }
  const row = await openPosition(ch, plan, pos, m, { market, side, size, lev, px, tp, sl });
  await admin.from("orders").insert({ user_id: c.user_id, challenge_id: ch.id, market, side, order_type: lp != null ? "limit" : "market", size_usd: size, leverage: lev, limit_price: lp, fill_price: px, tp_price: tp, sl_price: sl, status: "filled" });
  return { opened: { position_id: row.id, market, side, size_usd: size, leverage: lev, margin: Number(row.margin), entry_price: px, tp, sl } };
}

async function tpslCmd(c: any, m: Mids) {
  const { data: p } = await admin.from("positions").select("*").eq("id", c.position_id).eq("user_id", c.user_id).eq("status", "open").maybeSingle();
  if (!p) throw new UserErr("Position is already closed");
  const prm = c.params || {};
  const tp = num(prm.tp), sl = num(prm.sl);
  checkTpSl(p.side, mark(m, p), tp, sl);
  await admin.from("positions").update({ tp_price: tp, sl_price: sl }).eq("id", p.id);
  return { tpsl: { position_id: p.id, market: p.market, side: p.side, tp, sl, mark: mark(m, p) } };
}

async function cancelCmd(c: any) {
  const id = String((c.params || {}).order_id || "");
  const { data: o } = await admin.from("orders").update({ status: "cancelled" }).eq("id", id).eq("user_id", c.user_id).eq("status", "open").select("id,market,side,limit_price").maybeSingle();
  if (!o) throw new UserErr("Order not found or already filled");
  return { cancelled: { order_id: o.id, market: o.market, side: o.side, limit_price: Number(o.limit_price) } };
}

// Evaluates every active challenge that has open positions or resting limit orders.
async function monitor(m: Mids, started: number) {
  const pairs = new Map<string, string>();
  const { data: ps } = await admin.from("positions").select("challenge_id,user_id").eq("status", "open").limit(500);
  const { data: os } = await admin.from("orders").select("challenge_id,user_id").eq("status", "open").eq("order_type", "limit").limit(500);
  for (const r of [...(ps || []), ...(os || [])]) pairs.set(r.challenge_id, r.user_id);
  let n = 0;
  for (const [chId, uid] of pairs) {
    if (n >= 80 || Date.now() - started > 90000) break;
    try { await refresh(chId, uid, m); n++; } catch (e) { console.error("monitor", chId, e); }
  }
  return n;
}

Deno.serve(async (req: Request) => {
  if (req.method !== "POST") return json({ error: "POST only" }, 405);
  const { data: secret } = await admin.rpc("bot_executor_secret");
  if (!secret || req.headers.get("x-bot-secret") !== secret) return json({ error: "Forbidden" }, 403);
  const started = Date.now();
  const { data: cmds, error } = await admin.rpc("bot_claim", { p_limit: 20 });
  if (error) { console.error(error); return json({ error: "claim failed" }, 500); }
  let m: Mids | null = null; let priceErr: string | null = null;
  try { m = await mids(); } catch (e) { priceErr = (e as Error).message; }
  let done = 0, failed = 0;
  for (const c of cmds || []) {
    const finish = (status: string, err: string | null, result: unknown) =>
      admin.from("bot_commands").update({ status, error: err, result, processed_at: new Date().toISOString() }).eq("id", c.id).eq("status", "processing");
    try {
      if (!m) { await admin.from("bot_commands").update({ status: "pending", claimed_at: null }).eq("id", c.id); continue; } // retry on next sweep
      const { data: link } = await admin.from("telegram_links").select("can_close,can_trade").eq("user_id", c.user_id).eq("chat_id", c.chat_id).maybeSingle();
      if (!link) { await finish("failed", "Telegram is not linked", null); failed++; continue; }
      if (["open", "set_tpsl", "cancel_order"].includes(c.kind)) {
        if (!link.can_trade) { await finish("failed", "Managing orders from Telegram is turned off", null); failed++; continue; }
        const result = c.kind === "open" ? await openCmd(c, m) : c.kind === "set_tpsl" ? await tpslCmd(c, m) : await cancelCmd(c);
        await finish("done", null, result); done++; continue;
      }
      if (!link.can_close) { await finish("failed", "Closing from Telegram is turned off", null); failed++; continue; }
      const closed: any[] = [];
      if (c.kind === "close") {
        const { data: p } = await admin.from("positions").select("challenge_id").eq("id", c.position_id).eq("user_id", c.user_id).eq("status", "open").maybeSingle();
        if (!p) { await finish("failed", "Position is already closed", null); failed++; continue; }
        await closeForChallenge(p.challenge_id, c.user_id, c.position_id, m, closed);
      } else if (c.kind === "close_all") {
        const { data: ps } = await admin.from("positions").select("challenge_id").eq("user_id", c.user_id).eq("status", "open");
        for (const chId of [...new Set((ps || []).map((x: any) => x.challenge_id))]) await closeForChallenge(chId as string, c.user_id, null, m, closed);
      } else { await finish("failed", "Unknown command", null); failed++; continue; }
      await finish("done", null, { closed, total_pnl: closed.reduce((s, x) => s + x.realized_pnl, 0) }); done++;
    } catch (e) {
      if (e instanceof UserErr) { await finish("failed", e.message, null); failed++; continue; }
      console.error(e); await finish("failed", "Server error", null); failed++;
    }
  }
  let monitored = 0;
  if (m) { try { monitored = await monitor(m, started); } catch (e) { console.error("monitor failed", e); } }
  return json({ processed: (cmds || []).length, done, failed, monitored, price_error: priceErr });
});
