# Elyfund Telegram bot

Button-driven trading console: home screen, open trade, positions (tap to close), account/evaluation progress,
history, prices, alerts. Everything the website allows via the bot: market/limit orders, take-profit / stop-loss, cancel orders, close.

## Setup
1. **BotFather**: create the bot, copy the token.
2. **Render**: push this folder to GitHub -> New -> Blueprint (uses `render.yaml`), or a Web Service with
   build `pip install -r requirements.txt`, start `python bot.py`. Set env vars from `.env.example`.
3. **Uptime bot**: ping `https://<your-service>.onrender.com/health` every 5 minutes (Render free sleeps after 15 min idle).
4. Run only ONE instance (two pollers on one token conflict).

## Screens
Home (equity, margin, evaluation progress), Positions (🟩/🟥 PnL meters, long/short exposure bar), Position detail (TP/SL scenarios), Orders, Account (win-rate / days / drawdown bars), History (win/loss streak), Prices, Settings and a built-in Guide (/guide) with how-to pages.

## Flow
- `/home` menu: Open trade, Positions, Account, History, Prices, Close all, Settings, Refresh.
- Open trade: market -> (optional limit price) -> long/short -> leverage -> size (25/50/75/Max % or custom) -> confirm.
- Positions: tap one to set take-profit / stop-loss (presets or custom price), clear them, or close. Orders: list and cancel resting limit orders.
- Orders and closes are queued in `bot_commands` and executed by the `bot-executor` edge function with the same rules
  as the website (max positions, leverage, margin, win-rate evaluation, drawdown).

## Alerts (when alerts are on)
Position opened / closed / liquidated, challenge live / passed / funded / failed, drawdown (and daily loss, if the plan has one)
warnings at 80%, evaluation ends in 24h, payout status changes. Admin (ADMIN_CHAT_IDS): /stats, new challenges, payout requests.

## Notes
- Linking needs a code from the dashboard (`rpc('create_telegram_link_code')`).
- Permissions per link: `telegram_links.can_close`, `telegram_links.can_trade` (both default true).
- Only works in private chats (the chat id authorises trades).
- Not supported by the database/site, so not in the bot: partial close, add margin.
- The `bot-executor` function also runs every minute (cron) and enforces TP/SL, limit fills, liquidation and drawdown for challenges with open positions/orders, even when the website is closed.
