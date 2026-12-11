'use strict';

const http = require('node:http');
const fs = require('node:fs');
const path = require('node:path');
const { URL } = require('node:url');
const WebSocket = require('ws');
const { FRAME_SECONDS, marketSlug, normalizeMarket, bookSummary } = require('./lib/markets');

const PORT = Number(process.env.PORT || 3000);
const OPENAI_MODEL = process.env.OPENAI_MODEL || 'gpt-6.2-astra';
const GAMMA = 'https://gamma-api.polymarket.com';
const POLY_WS = 'wss://ws-subscriptions-clob.polymarket.com/ws/market';
const PUBLIC_DIR = path.join(__dirname, 'public');
const states = Object.fromEntries(Object.keys(FRAME_SECONDS).map(tf => [tf, {
  timeframe: tf, market: null, books: {}, lastEventAt: null, connection: 'discovering',
  signal: null, history: [], lastAiAt: null, lastAiError: null, pending: false
}]));
const clients = new Set();
let marketSocket = null;
let reconnectTimer = null;
let heartbeatTimer = null;
let lastSubscriptionKey = '';
let shuttingDown = false;

function nowIso() { return new Date().toISOString(); }
function safeNumber(value) { const n = Number(value); return Number.isFinite(n) ? n : null; }

function snapshotFor(tf) {
  const state = states[tf];
  const market = state.market;
  const up = market ? bookSummary(state.books[market.upTokenId]) : null;
  const down = market ? bookSummary(state.books[market.downTokenId]) : null;
  const upPrice = up?.midpoint ?? (Number.isFinite(market?.initialUpPrice) ? market.initialUpPrice : null);
  const downPrice = down?.midpoint ?? (Number.isFinite(market?.initialDownPrice) ? market.initialDownPrice : null);
  const lastEventMs = state.lastEventAt ? Date.parse(state.lastEventAt) : null;
  return {
    timeframe: tf,
    market: market ? { slug: market.slug, question: market.question, url: market.url, endTime: market.endTime, startTime: market.startTime } : null,
    connection: state.connection,
    dataAt: state.lastEventAt,
    dataAgeMs: lastEventMs ? Math.max(0, Date.now() - lastEventMs) : null,
    up: { ...up, price: upPrice },
    down: { ...down, price: downPrice },
    signal: state.signal,
    lastAiAt: state.lastAiAt,
    lastAiError: state.lastAiError,
    history: state.history.slice(-90)
  };
}

function publicState() {
  return { ok: true, provider: 'Polymarket', model: OPENAI_MODEL, serverTime: nowIso(), aiConfigured: Boolean(process.env.OPENAI_API_KEY), streamConnected: Boolean(marketSocket && marketSocket.readyState === WebSocket.OPEN), timeframes: { '5m': snapshotFor('5m'), '15m': snapshotFor('15m') } };
}

function broadcast() {
  const message = JSON.stringify({ type: 'state', state: publicState() });
  for (const client of clients) if (client.readyState === WebSocket.OPEN) client.send(message);
}

async function fetchJson(url, label) {
  const response = await fetch(url, { headers: { accept: 'application/json', 'user-agent': 'Rhazisbot/2.0' }, signal: AbortSignal.timeout(9000) });
  if (!response.ok) throw new Error(`${label} returned HTTP ${response.status}`);
  return response.json();
}

async function lookupMarket(tf) {
  const duration = FRAME_SECONDS[tf];
  const now = Date.now();
  // The short-term series are timestamped by the UTC start of each interval.
  for (const offset of [0, -1, 1, -2, 2]) {
    const slug = marketSlug(tf, now, offset);
    let records = [];
    try {
      const data = await fetchJson(`${GAMMA}/markets?slug=${encodeURIComponent(slug)}`, 'Polymarket Gamma API');
      records = Array.isArray(data) ? data : data?.markets || [];
    } catch (error) {
      console.warn(`[${tf}] market lookup failed for ${slug}: ${error.message}`);
    }
    if (!records.length) {
      try {
        const data = await fetchJson(`${GAMMA}/events?slug=${encodeURIComponent(slug)}`, 'Polymarket Gamma events API');
        const event = Array.isArray(data) ? data[0] : data;
        records = Array.isArray(event?.markets) ? event.markets : (event ? [event] : []);
      } catch { /* The market endpoint is the primary lookup. */ }
    }
    const record = records.find(r => String(r.slug || '') === slug) || records[0];
    const market = normalizeMarket(record, tf, slug);
    if (market && (!market.endTime || market.endTime > now) && (!market.startTime || market.startTime <= now + duration * 1000)) return market;
  }
  // Fallback: scan recent active markets with matching prefix (handles clock skew / delayed listing).
  try {
    const prefix = `btc-updown-${tf}-`;
    const data = await fetchJson(`${GAMMA}/markets?active=true&closed=false&limit=30`, 'Polymarket Gamma scan');
    const list = Array.isArray(data) ? data : data?.markets || [];
    const candidates = list
      .filter(r => String(r.slug || '').startsWith(prefix))
      .map(r => normalizeMarket(r, tf, r.slug))
      .filter(m => m && (!m.endTime || m.endTime > now))
      .sort((a, b) => (b.startTime || 0) - (a.startTime || 0));
    if (candidates[0]) {
      console.log(`[${tf}] fallback matched ${candidates[0].slug}`);
      return candidates[0];
    }
  } catch (error) {
    console.warn(`[${tf}] fallback scan failed: ${error.message}`);
  }
  return null;
}

function applyBookSnapshot(assetId, bids, asks) {
  const state = findStateForToken(assetId);
  if (!state) return;
  state.books[assetId] = {
    bids: Array.isArray(bids) ? bids.map(x => ({ price: String(x.price), size: String(x.size) })) : [],
    asks: Array.isArray(asks) ? asks.map(x => ({ price: String(x.price), size: String(x.size) })) : []
  };
}

function findStateForToken(assetId) {
  return Object.values(states).find(s => s.market && [s.market.upTokenId, s.market.downTokenId].includes(String(assetId))) || null;
}

function applyPriceChange(change) {
  const assetId = String(change.asset_id || '');
  const state = findStateForToken(assetId);
  if (!state) return;
  const book = state.books[assetId] || (state.books[assetId] = { bids: [], asks: [] });
  const side = String(change.side || '').toUpperCase() === 'BUY' ? 'bids' : 'asks';
  const levels = book[side];
  const price = String(change.price);
  const index = levels.findIndex(level => String(level.price) === price);
  if (Number(change.size) <= 0) {
    if (index >= 0) levels.splice(index, 1);
  } else if (index >= 0) levels[index].size = String(change.size);
  else levels.push({ price, size: String(change.size) });
  if (change.best_bid != null) book.bestBid = Number(change.best_bid);
  if (change.best_ask != null) book.bestAsk = Number(change.best_ask);
}

function recordMarketEvent(tf, eventTime) {
  const state = states[tf];
  state.lastEventAt = eventTime || nowIso();
  const snap = snapshotFor(tf);
  if (snap.up.price !== null || snap.down.price !== null) {
    state.history.push({ t: Date.now(), up: snap.up.price, down: snap.down.price });
    const cutoff = Date.now() - FRAME_SECONDS[tf] * 1000 * 2;
    state.history = state.history.filter(p => p.t >= cutoff).slice(-600);
  }
  state.connection = 'live';
  maybeAnalyze(tf, snap);
}

function handleMarketMessage(raw) {
  let data;
  try { data = JSON.parse(raw.toString()); } catch { return; }
  const messages = Array.isArray(data) ? data : [data];
  for (const event of messages) {
    if (!event || typeof event !== 'object') continue;
    const eventTimestamp = Number(event.timestamp);
    const eventTime = Number.isFinite(eventTimestamp) ? new Date(eventTimestamp).toISOString() : nowIso();
    if (event.event_type === 'book') {
      applyBookSnapshot(event.asset_id, event.bids, event.asks);
      const state = findStateForToken(event.asset_id);
      if (state) recordMarketEvent(state.timeframe, eventTime);
    } else if (event.event_type === 'price_change') {
      for (const change of event.price_changes || []) {
        applyPriceChange(change);
        const state = findStateForToken(change.asset_id);
        if (state) recordMarketEvent(state.timeframe, eventTime);
      }
    } else if (event.event_type === 'last_trade_price') {
      const state = findStateForToken(event.asset_id);
      if (state) {
        const book = state.books[event.asset_id] || (state.books[event.asset_id] = { bids: [], asks: [] });
        book.lastTrade = safeNumber(event.price);
        recordMarketEvent(state.timeframe, eventTime);
      }
    } else if (event.event_type === 'best_bid_ask') {
      const state = findStateForToken(event.asset_id);
      if (state) {
        const book = state.books[event.asset_id] || (state.books[event.asset_id] = { bids: [], asks: [] });
        if (event.best_bid != null) book.bestBid = Number(event.best_bid);
        if (event.best_ask != null) book.bestAsk = Number(event.best_ask);
        recordMarketEvent(state.timeframe, eventTime);
      }
    } else if (event.event_type === 'market_resolved') {
      for (const state of Object.values(states)) if (state.market?.conditionId === event.market) {
        state.connection = 'resolved';
        state.signal = { action: 'WAIT', strength: 0, reason: 'This Polymarket contract has resolved.', factors: [], updatedAt: nowIso(), entry: null };
      }
    }
  }
  broadcast();
}

function subscribeToCurrentMarkets() {
  if (!marketSocket || marketSocket.readyState !== WebSocket.OPEN) return;
  const tokenIds = Object.values(states).flatMap(s => s.market ? [s.market.upTokenId, s.market.downTokenId] : []);
  const key = [...new Set(tokenIds)].sort().join('|');
  if (!key || key === lastSubscriptionKey) return;
  // Reconnect to ensure the server receives a clean, complete asset subscription.
  lastSubscriptionKey = key;
  marketSocket.close(4000, 'Refreshing Polymarket subscriptions');
}

function connectMarketSocket() {
  if (shuttingDown) return;
  clearTimeout(reconnectTimer);
  marketSocket = new WebSocket(POLY_WS);
  for (const state of Object.values(states)) if (state.market) state.connection = 'connecting';
  marketSocket.on('open', () => {
    const tokenIds = Object.values(states).flatMap(s => s.market ? [s.market.upTokenId, s.market.downTokenId] : []);
    lastSubscriptionKey = [...new Set(tokenIds)].sort().join('|');
    if (tokenIds.length) marketSocket.send(JSON.stringify({ assets_ids: [...new Set(tokenIds)], type: 'market', custom_feature_enabled: true }));
    clearInterval(heartbeatTimer);
    heartbeatTimer = setInterval(() => {
      if (marketSocket?.readyState === WebSocket.OPEN) marketSocket.send('PING');
    }, 10000);
    broadcast();
  });
  marketSocket.on('message', handleMarketMessage);
  marketSocket.on('error', error => console.error('Polymarket WebSocket error:', error.message));
  marketSocket.on('close', () => {
    clearInterval(heartbeatTimer);
    for (const state of Object.values(states)) if (state.market && state.connection !== 'resolved') state.connection = 'reconnecting';
    broadcast();
    if (!shuttingDown) reconnectTimer = setTimeout(connectMarketSocket, 2500);
  });
}

let refreshInFlight = false;
async function refreshMarkets() {
  if (refreshInFlight) return;
  refreshInFlight = true;
  try {
  const results = await Promise.all(Object.keys(FRAME_SECONDS).map(async tf => {
    const state = states[tf];
    const expectedSlug = marketSlug(tf);
    if (state.lastLookupBucket === expectedSlug && Date.now() < (state.retryLookupAt || 0)) return;
    state.lastLookupBucket = expectedSlug;
    state.retryLookupAt = Date.now() + 15000;
    try {
      const market = await lookupMarket(tf);
      const current = states[tf].market;
      if (market && current?.slug !== market.slug) {
        states[tf].market = market;
        states[tf].books = {};
        states[tf].history = [];
        states[tf].signal = null;
        states[tf].lastAiAt = null;
        states[tf].lastAiError = null;
        states[tf].lastEventAt = null;
        states[tf].connection = 'connecting';
        states[tf].retryLookupAt = 0;
        console.log(`[${tf}] tracking ${market.slug}`);
        if (marketSocket && marketSocket.readyState === WebSocket.OPEN) {
          marketSocket.close(4001, 'New Polymarket interval');
        }
      } else if (!market && (!current || current.slug !== expectedSlug)) {
        states[tf].market = null;
        states[tf].books = {};
        states[tf].signal = null;
        states[tf].history = [];
        states[tf].connection = 'market-not-found';
        if (marketSocket && marketSocket.readyState === WebSocket.OPEN) marketSocket.close(4002, 'No active contract for new interval yet');
      }
    } catch (error) {
      states[tf].connection = 'error';
      states[tf].lastAiError = `Market discovery: ${error.message}`;
    }
  }));
  if (marketSocket && marketSocket.readyState === WebSocket.OPEN) subscribeToCurrentMarkets();
  broadcast();
  return results;
  } finally { refreshInFlight = false; }
}

function meaningfulChange(tf, snap) {
  const state = states[tf];
  const last = state._lastAiTrigger;
  if (!last) return true;
  const currentUp = snap.up.price;
  const currentDown = snap.down.price;
  const upDelta = currentUp == null || last.up == null ? 0 : Math.abs(currentUp - last.up);
  const downDelta = currentDown == null || last.down == null ? 0 : Math.abs(currentDown - last.down);
  const elapsed = Date.now() - last.at;
  return Math.max(upDelta, downDelta) >= 0.01 || elapsed >= 15000;
}

function maybeAnalyze(tf, snap) {
  const state = states[tf];
  if (!process.env.OPENAI_API_KEY || state.pending || state.connection !== 'live') return;
  if (snap.dataAgeMs > 15000 || snap.up.price == null || snap.down.price == null) return;
  if (!meaningfulChange(tf, snap)) return;
  clearTimeout(state._aiTimer);
  state._aiTimer = setTimeout(() => runAiAnalysis(tf), 900);
}

async function runAiAnalysis(tf) {
  const state = states[tf];
  if (state.pending || !state.market) return;
  const snap = snapshotFor(tf);
  if (snap.up.price == null || snap.down.price == null || snap.dataAgeMs > 15000) return;
  state.pending = true;
  state._lastAiTrigger = { at: Date.now(), up: snap.up.price, down: snap.down.price };
  broadcast();
  try {
    const marketData = {
      source: 'Polymarket public CLOB market WebSocket',
      timeframe: tf,
      question: state.market.question,
      resolutionRules: state.market.description,
      marketUrl: state.market.url,
      marketEndTime: state.market.endTime ? new Date(state.market.endTime).toISOString() : null,
      observedAt: nowIso(),
      up: snap.up,
      down: snap.down,
      recentOddsHistory: state.history.slice(-90).map(p => ({ secondsAgo: Math.round((Date.now() - p.t) / 1000), up: p.up, down: p.down }))
    };
    const instructions = `You are Rhazisbot, a cautious AI analyst for Polymarket Bitcoin Up or Down binary contracts. Analyze ONLY the supplied Polymarket order-book, trade, odds and recent odds-history data. Do not use or claim to have BTC spot candles or any other exchange feed. A BUY_UP call means buying the Polymarket Up outcome token; BUY_DOWN means buying the Down outcome token; WAIT means no trade. Contract prices from 0 to 1 are market-implied odds, not BTC spot prices. Analyze momentum, bid/ask spreads, available depth, book imbalance, recent price changes, liquidity and time remaining. Avoid chasing wide spreads or thin books. If the evidence is mixed, the market is illiquid, the data is stale, the edge is unclear, or the supplied history is too short, choose WAIT. Do not force a signal. The strength is a subjective model-strength score, NOT a win probability. estimatedUpProbability is your own cautious estimate in percent, not guaranteed or statistically calibrated. A BUY_UP or BUY_DOWN is only allowed when your estimated probability exceeds the relevant current best ask by a meaningful margin; otherwise WAIT. Do not invent missing values. Return only the required JSON.`;
    const schema = {
      type: 'object', additionalProperties: false, required: ['action', 'strength', 'estimatedUpProbability', 'reason', 'factors', 'risk'],
      properties: {
        action: { type: 'string', enum: ['BUY_UP', 'BUY_DOWN', 'WAIT'] },
        strength: { type: 'integer', minimum: 0, maximum: 100 },
        estimatedUpProbability: { type: 'integer', minimum: 0, maximum: 100 },
        reason: { type: 'string' },
        factors: { type: 'array', items: { type: 'string' } },
        risk: { type: 'string', enum: ['LOW', 'MEDIUM', 'HIGH'] }
      }
    };
    const response = await fetch('https://api.openai.com/v1/responses', {
      method: 'POST',
      headers: { authorization: `Bearer ${process.env.OPENAI_API_KEY}`, 'content-type': 'application/json' },
      body: JSON.stringify({ model: OPENAI_MODEL, instructions, input: JSON.stringify(marketData), max_output_tokens: 700, text: { format: { type: 'json_schema', name: 'polymarket_btc_signal', strict: true, schema } } }),
      signal: AbortSignal.timeout(20000)
    });
    if (!response.ok) throw new Error(`OpenAI returned HTTP ${response.status}: ${(await response.text()).slice(0, 300)}`);
    const payload = await response.json();
    const text = payload.output_text || (payload.output || []).flatMap(x => x.content || []).filter(x => x.type === 'output_text').map(x => x.text).join('\n');
    const parsed = JSON.parse(String(text).trim().replace(/^```json\s*/i, '').replace(/```$/, ''));
    let action = parsed.action;
    const upAsk = snap.up.ask;
    const downAsk = snap.down.ask;
    const upOdds = snap.up.price;
    const downOdds = snap.down.price;
    const estimatedUp = Math.max(0, Math.min(100, Number(parsed.estimatedUpProbability)));
    const edgeUp = upAsk == null ? -1 : estimatedUp / 100 - upAsk;
    const edgeDown = downAsk == null ? -1 : (1 - estimatedUp / 100) - downAsk;
    const selectedSpread = action === 'BUY_UP' ? snap.up.spread : action === 'BUY_DOWN' ? snap.down.spread : null;
    const selectedAsk = action === 'BUY_UP' ? upAsk : action === 'BUY_DOWN' ? downAsk : null;
    const selectedEdge = action === 'BUY_UP' ? edgeUp : action === 'BUY_DOWN' ? edgeDown : 0;
    if (!['BUY_UP', 'BUY_DOWN', 'WAIT'].includes(action) || !Number.isFinite(estimatedUp)) throw new Error('AI returned an invalid signal schema');
    // Deterministic safety gate: a call is downgraded unless it has a real ask, usable spread, and a minimum model-vs-ask edge.
    if (action !== 'WAIT' && (selectedAsk == null || selectedSpread == null || selectedSpread > 0.10 || selectedEdge < 0.04 || Number(parsed.strength) < 55)) action = 'WAIT';
    state.signal = {
      action,
      strength: Math.max(0, Math.min(100, Math.round(Number(parsed.strength) || 0))),
      estimatedUpProbability: Math.round(estimatedUp),
      marketUpOdds: upOdds,
      marketDownOdds: downOdds,
      entryAsk: action === 'BUY_UP' ? upAsk : action === 'BUY_DOWN' ? downAsk : null,
      estimatedEdge: action === 'BUY_UP' ? edgeUp : action === 'BUY_DOWN' ? edgeDown : null,
      reason: String(parsed.reason || '').slice(0, 500),
      factors: Array.isArray(parsed.factors) ? parsed.factors.slice(0, 6).map(x => String(x).slice(0, 160)) : [],
      risk: ['LOW', 'MEDIUM', 'HIGH'].includes(parsed.risk) ? parsed.risk : 'HIGH',
      updatedAt: nowIso(),
      model: OPENAI_MODEL,
      marketSlug: state.market.slug
    };
    state.lastAiAt = state.signal.updatedAt;
    state.lastAiError = null;
    console.log(`[${tf}] AI ${action} strength=${state.signal.strength} edge=${selectedEdge.toFixed(3)}`);
  } catch (error) {
    state.lastAiError = error.message;
    console.error(`[${tf}] AI analysis failed:`, error.message);
  } finally {
    state.pending = false;
    broadcast();
  }
}

function sendJson(res, status, value) {
  const body = JSON.stringify(value);
  res.writeHead(status, { 'content-type': 'application/json; charset=utf-8', 'cache-control': 'no-store', 'content-length': Buffer.byteLength(body) });
  res.end(body);
}

const server = http.createServer((req, res) => {
  const url = new URL(req.url, `http://${req.headers.host || 'localhost'}`);
  if (url.pathname === '/api/health' || url.pathname === '/api/state') {
    return sendJson(res, 200, url.pathname.endsWith('/health') ? { ok: true, provider: 'Polymarket', aiConfigured: Boolean(process.env.OPENAI_API_KEY), streamConnected: Boolean(marketSocket && marketSocket.readyState === WebSocket.OPEN), time: nowIso() } : publicState());
  }
  const requestPath = url.pathname === '/' ? '/index.html' : decodeURIComponent(url.pathname);
  const filePath = path.resolve(PUBLIC_DIR, `.${requestPath}`);
  if (!filePath.startsWith(PUBLIC_DIR + path.sep)) return sendJson(res, 403, { error: 'Forbidden' });
  fs.readFile(filePath, (error, content) => {
    if (error) return sendJson(res, 404, { error: 'Not found' });
    const ext = path.extname(filePath);
    const types = { '.html': 'text/html; charset=utf-8', '.css': 'text/css; charset=utf-8', '.js': 'text/javascript; charset=utf-8', '.svg': 'image/svg+xml' };
    res.writeHead(200, { 'content-type': types[ext] || 'application/octet-stream', 'cache-control': ext === '.html' ? 'no-cache' : 'public, max-age=300' });
    res.end(content);
  });
});

const wss = new WebSocket.Server({ server, path: '/live' });
wss.on('connection', socket => {
  clients.add(socket);
  socket.send(JSON.stringify({ type: 'state', state: publicState() }));
  socket.on('close', () => clients.delete(socket));
  socket.on('error', () => clients.delete(socket));
});

server.listen(PORT, async () => {
  console.log(`Rhazisbot live service listening on ${PORT}`);
  if (!process.env.OPENAI_API_KEY) console.warn('OPENAI_API_KEY is missing: live Polymarket odds will work, but AI signals will remain unavailable.');
  await refreshMarkets();
  connectMarketSocket();
  // Re-discover only when the UTC interval rolls over; the actual market prices arrive over WebSocket.
  setInterval(() => {
    const changed = Object.keys(FRAME_SECONDS).some(tf => states[tf].market?.slug !== marketSlug(tf));
    if (changed) refreshMarkets();
  }, 1000);
  // Detect stale/disconnected feeds and publish status. This is a watchdog, not a market-data polling loop.
  setInterval(() => {
    for (const state of Object.values(states)) {
      const age = state.lastEventAt ? Date.now() - Date.parse(state.lastEventAt) : Infinity;
      if (state.connection === 'live' && age > 20000) state.connection = 'stale';
    }
    broadcast();
  }, 3000);
});

function shutdown() {
  shuttingDown = true;
  clearTimeout(reconnectTimer);
  clearInterval(heartbeatTimer);
  for (const state of Object.values(states)) clearTimeout(state._aiTimer);
  try { marketSocket?.close(); } catch {}
  server.close(() => process.exit(0));
  setTimeout(() => process.exit(0), 5000).unref();
}
process.on('SIGTERM', shutdown);
process.on('SIGINT', shutdown);
