import "jsr:@supabase/functions-js/edge-runtime.d.ts";
import { createClient } from "npm:@supabase/supabase-js@2.45.4";

// Drains queued Telegram-bot commands (open / close / close_all). Takes no user input: it only processes
// rows the bot queued through bot.request_open / bot.request_close. Called by a DB trigger + a 1-minute cron sweep.
// Trading rules mirror the `trade` edge function (v3): win-rate evaluation, optional daily loss, max positions.
const admin = createClient(Deno.env.get("SUPABASE_URL")!, Deno.env.get("SUPABASE_SERVICE_ROLE_KEY")!, { auth: { persistSession: false } });
const ACTIVE = ["phase1", "phase2", "funded"];
const MAINT = 0.005;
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

// Same rules as the trade function: liquidation, drawdown, daily loss (if the plan has one) and the evaluation
// (win rate, trading days, time limit), plus the older profit-target phases.
async function evaluate(ch: any, plan: any, pos: any[], m: Mids) {
  if (!ACTIVE.includes(ch.status)) return pos;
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

async function openPos(c: any, m: Mids) {
  const prm = c.params || {};
  const pf = await perps();
  const market = Object.keys(pf).find((k) => k.toLowerCase() === String(prm.market || "").toLowerCase());
  const side = String(prm.side || "");
  const size = Number(prm.size_usd), lev = Math.floor(Number(prm.leverage));
  if (!market || m[market] == null) throw new UserErr("Unknown or unavailable market");
  if (side !== "long" && side !== "short") throw new UserErr("Bad side");
  if (!isFinite(size) || size < 10) throw new UserErr("Minimum order value is $10");

  const { data: c0 } = await admin.from("challenges").select("id").eq("user_id", c.user_id).in("status", ACTIVE).order("created_at", { ascending: false }).limit(1).maybeSingle();
  if (!c0) throw new UserErr("You have no active challenge");
  const { ch, plan, pos } = await load(c0.id, c.user_id);
  const open = await evaluate(ch, plan, pos, m); // same refresh the site does before opening
  if (!ACTIVE.includes(ch.status)) throw new UserErr(ch.status === "failed" ? `Challenge failed: ${ch.fail_reason || "rules breached"}` : "This challenge is not active");
  if (plan.max_positions && open.length >= Number(plan.max_positions)) throw new UserErr(`Max ${plan.max_positions} open positions`);
  const maxLev = Math.min(Number(plan.max_leverage), pf[market].maxLev);
  if (!(lev >= 1 && lev <= maxLev)) throw new UserErr(`Leverage must be 1 to ${maxLev}x`);
  const margin = size / lev;
  const equity = Number(ch.balance) + open.reduce((s: number, p: any) => s + pnl(p, mark(m, p)), 0);
  const used = open.reduce((s: number, p: any) => s + Number(p.margin), 0);
  if (margin > Math.max(0, equity - used) + 1e-9) throw new UserErr("Not enough available margin");

  const px = m[market];
  const { data: ins, error } = await admin.from("positions").insert({
    user_id: c.user_id, challenge_id: ch.id, market, side, size_usd: size, leverage: lev, margin, entry_price: px, qty: size / px,
  }).select("id").single();
  if (error) throw error;
  await admin.from("orders").insert({ user_id: c.user_id, challenge_id: ch.id, market, side, order_type: "market", size_usd: size, leverage: lev, fill_price: px, status: "filled" });
  return { position_id: ins.id, market, side, size_usd: size, leverage: lev, margin, entry_price: px };
}

Deno.serve(async (req: Request) => {
  if (req.method !== "POST") return json({ error: "POST only" }, 405);
  const { data: secret } = await admin.rpc("bot_executor_secret");
  if (!secret || req.headers.get("x-bot-secret") !== secret) return json({ error: "Forbidden" }, 403);
  const { data: cmds, error } = await admin.rpc("bot_claim", { p_limit: 20 });
  if (error) { console.error(error); return json({ error: "claim failed" }, 500); }
  if (!cmds?.length) return json({ processed: 0 });
  let m: Mids | null = null; let priceErr: string | null = null;
  try { m = await mids(); } catch (e) { priceErr = (e as Error).message; }
  let done = 0, failed = 0;
  for (const c of cmds) {
    const finish = (status: string, err: string | null, result: unknown) =>
      admin.from("bot_commands").update({ status, error: err, result, processed_at: new Date().toISOString() }).eq("id", c.id).eq("status", "processing");
    try {
      if (!m) { await admin.from("bot_commands").update({ status: "pending", claimed_at: null }).eq("id", c.id); continue; } // retry on next sweep
      const { data: link } = await admin.from("telegram_links").select("can_close,can_trade").eq("user_id", c.user_id).eq("chat_id", c.chat_id).maybeSingle();
      if (!link) { await finish("failed", "Telegram is not linked", null); failed++; continue; }
      if (c.kind === "open") {
        if (!link.can_trade) { await finish("failed", "Opening positions from Telegram is turned off", null); failed++; continue; }
        const opened = await openPos(c, m);
        await finish("done", null, { opened }); done++; continue;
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
  return json({ processed: cmds.length, done, failed, price_error: priceErr });
});
