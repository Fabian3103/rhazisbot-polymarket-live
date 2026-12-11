# Rhazisbot — Polymarket live BTC 5m / 15m AI monitor

This version replaces Coinbase candle polling with Polymarket's active BTC Up or Down 5-minute and 15-minute contracts.

## What it does

- Discovers the current `btc-updown-5m-<UTC bucket>` and `btc-updown-15m-<UTC bucket>` contracts through Polymarket Gamma.
- Connects to Polymarket's public CLOB market WebSocket and subscribes to the Up and Down outcome token IDs.
- Maintains the live order books from `book`, `price_change`, `last_trade_price`, and `best_bid_ask` events.
- Pushes current odds, book state, and AI calls to the browser over the app's own WebSocket (`/live`). The browser also polls `/api/state` every 4s as a fallback if the socket is quiet.
- Runs as a persistent Node web service, so the Polymarket stream and event-triggered AI analysis continue while the dashboard is closed, provided the hosting instance remains running.
- Uses the OpenAI Responses API server-side. `OPENAI_API_KEY` is never sent to the browser.
- Calls the AI after initial live books and meaningful market changes, with a short debounce and a deterministic minimum-edge/spread safety gate. It does not make a new AI call for every tiny order-book event.
- Shows WAIT / stale / reconnecting states instead of pretending to have a current call when data is missing.
- Dashboard chart plots live UP (green) and DOWN (red) implied odds for the current window and marks the latest BUY UP / BUY DOWN signal. A strategy snapshot panel shows action, edge, risk, and the safety-gate note.

## Deploy on Render

1. Put this project folder in a GitHub repository.
2. In Render, choose **New → Blueprint** and connect the repository. Render reads `render.yaml` and creates a persistent web service.
3. In the Render service's Environment settings, add `OPENAI_API_KEY` as a secret. Create the key in the OpenAI developer platform; do not put it in the HTML, GitHub, or this chat.
4. Set `OPENAI_MODEL` to a model ID that your API project is allowed to use. The default is `gpt-6.2-astra`; if your API project does not have access to that ID, replace it with an enabled model ID.
5. Deploy and open the Render URL. `/api/health` should show `ok: true`, `aiConfigured: true`, and `streamConnected: true` after the market feed connects.

The Blueprint uses Render's `starter` plan so the service does not intentionally sleep between visits. A free/sleeping host is not suitable for an always-on market listener. Hosting and OpenAI API usage can incur separate charges.

## Local development

Requires Node.js 20+.

```bash
npm install
cp .env.example .env
# Set OPENAI_API_KEY and OPENAI_MODEL in your environment
npm test
npm start
```

Open `http://localhost:3000`.

## Signal meaning and limitations

- `BUY UP` means the AI favors buying the Polymarket Up outcome token.
- `BUY DOWN` means it favors buying the Down outcome token.
- `WAIT` means no trade call is being made.
- The displayed odds are Polymarket contract prices (implied probabilities), not BTC spot prices.
- The signal's strength is a subjective model-strength rating, not a calibrated win probability. The server downgrades a directional call to WAIT when the chosen outcome has no ask, the spread is too wide, the estimated model-vs-ask edge is too small, or model strength is too low.
- The AI sees Polymarket book/trade/odds history only. It does not see Coinbase candles or an independent BTC spot-price feed in this version.
- This is an analysis dashboard only; it does not place orders or guarantee outcomes. Verify the active contract's rules and resolution source on Polymarket.

## Operational notes

- Polymarket public market data is read-only and does not require a trading credential.
- The market WebSocket sends `PING` every 10 seconds and reconnects after disconnection.
- The app discovers the next timestamped market when the 5-minute/15-minute UTC bucket rolls over.
- For high-availability production use, add an external process monitor and persistent shared storage if you need AI signal history to survive service restarts.
