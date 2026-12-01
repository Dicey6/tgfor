# Nexor Telegram bot

Tracks positions, challenge risk, payouts; lets linked users close positions from Telegram.

## Setup
1. **BotFather**: create the bot, copy the token.
2. **Supabase**: nothing to expose. The bot calls `public.bot_link_account`, `public.bot_request_close` and `public.bot_unlink` (service role only).
3. **Render**: push this folder to GitHub -> New -> Blueprint (uses `render.yaml`), or a Web Service with
   build `pip install -r requirements.txt`, start `python bot.py`. Set env vars from `.env.example`.
4. **Uptime bot**: ping `https://<your-service>.onrender.com/health` every 5 minutes (Render free sleeps after 15 min idle).
5. Run only ONE instance (two pollers on one token conflict).

## Commands
/positions /account /history /prices /close /closeall /notify /unlink /help
Admin (ADMIN_CHAT_IDS): /stats + alerts for payout requests and new challenges.

## Alerts (when /notify is on)
Position opened / closed / liquidated, challenge activated / phase passed / funded / failed,
daily-loss and drawdown warnings at 80% of the limit, payout status changes.

## Notes
- The dashboard must call `rpc('create_telegram_link_code')` to show the user a link code.
- Close commands are executed by the `bot-executor` edge function, not by this bot.
- The bot only works in private chats (the chat id is what authorises a close).
- Alerts missed while the bot is down (more than ~15 min) aren't replayed.
