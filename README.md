# Elyfund Telegram bot

Button-driven trading console: home screen, open trade, positions (tap to close), account/evaluation progress,
history, prices, alerts. Everything the website allows via the bot: **open** and **close** positions.

## Setup
1. **BotFather**: create the bot, copy the token.
2. **Render**: push this folder to GitHub -> New -> Blueprint (uses `render.yaml`), or a Web Service with
   build `pip install -r requirements.txt`, start `python bot.py`. Set env vars from `.env.example`.
3. **Uptime bot**: ping `https://<your-service>.onrender.com/health` every 5 minutes (Render free sleeps after 15 min idle).
4. Run only ONE instance (two pollers on one token conflict).

## Flow
- `/home` menu: Open trade, Positions, Account, History, Prices, Close all, Settings, Refresh.
- Open trade: market -> long/short -> leverage -> size (25/50/75/Max % or custom) -> confirm.
- Orders and closes are queued in `bot_commands` and executed by the `bot-executor` edge function with the same rules
  as the website (max positions, leverage, margin, win-rate evaluation, drawdown).

## Alerts (when alerts are on)
Position opened / closed / liquidated, challenge live / passed / funded / failed, drawdown (and daily loss, if the plan has one)
warnings at 80%, evaluation ends in 24h, payout status changes. Admin (ADMIN_CHAT_IDS): /stats, new challenges, payout requests.

## Notes
- Linking needs a code from the dashboard (`rpc('create_telegram_link_code')`).
- Permissions per link: `telegram_links.can_close`, `telegram_links.can_trade` (both default true).
- Only works in private chats (the chat id authorises trades).
- Not supported by the database/site, so not in the bot: take-profit / stop-loss, partial close, add margin.
