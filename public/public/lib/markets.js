'use strict';

const FRAME_SECONDS = Object.freeze({ '5m': 300, '15m': 900 });

function parseJsonField(value) {
  if (Array.isArray(value)) return value;
  if (typeof value !== 'string') return [];
  try { const parsed = JSON.parse(value); return Array.isArray(parsed) ? parsed : []; }
  catch { return []; }
}

function marketSlug(timeframe, nowMs = Date.now(), offsetBuckets = 0) {
  const seconds = FRAME_SECONDS[timeframe];
  if (!seconds) throw new Error(`Unsupported timeframe: ${timeframe}`);
  const start = Math.floor(nowMs / 1000 / seconds) * seconds + offsetBuckets * seconds;
  return `btc-updown-${timeframe}-${start}`;
}

function normalizeMarket(record, timeframe, expectedSlug) {
  if (!record || typeof record !== 'object') return null;
  // Events sometimes nest the actual market under .markets[0]
  if ((!record.clobTokenIds && !record.clob_token_ids) && Array.isArray(record.markets) && record.markets[0]) {
    record = record.markets[0];
  }
  const outcomes = parseJsonField(record.outcomes).map(v => String(v));
  const tokenIds = parseJsonField(record.clobTokenIds || record.clob_token_ids).map(v => String(v));
  if (!outcomes.length || outcomes.length !== tokenIds.length || tokenIds.some(v => !v)) return null;
  const upIndex = outcomes.findIndex(v => /^(up|yes)$/i.test(v.trim()));
  const downIndex = outcomes.findIndex(v => /^(down|no)$/i.test(v.trim()));
  if (upIndex < 0 || downIndex < 0 || upIndex === downIndex) return null;
  const endDate = record.endDate || record.endDateIso || record.end_date_iso || null;
  const endMs = endDate ? Date.parse(endDate) : NaN;
  const slug = String(record.slug || expectedSlug || '');
  if (expectedSlug && slug && slug !== expectedSlug && !slug.startsWith(`btc-updown-${timeframe}-`)) return null;
  if (record.closed === true || record.active === false) return null;
  if (Number.isFinite(endMs) && endMs <= Date.now()) return null;
  const prices = parseJsonField(record.outcomePrices || record.outcome_prices);
  return {
    timeframe,
    slug,
    question: String(record.question || record.title || `Bitcoin Up or Down ${timeframe}`),
    conditionId: String(record.conditionId || record.condition_id || ''),
    upTokenId: tokenIds[upIndex],
    downTokenId: tokenIds[downIndex],
    startTime: Number(slug.match(/-(\d{10})$/)?.[1] || 0) * 1000 || null,
    endTime: Number.isFinite(endMs) ? endMs : null,
    url: slug ? `https://polymarket.com/event/${encodeURIComponent(slug)}` : 'https://polymarket.com/crypto/15M',
    description: String(record.description || '').slice(0, 1800),
    initialUpPrice: Number(prices[upIndex]),
    initialDownPrice: Number(prices[downIndex])
  };
}

function bestLevel(levels, direction) {
  if (!Array.isArray(levels) || !levels.length) return null;
  const values = levels.map(level => ({ price: Number(level.price), size: Number(level.size) }))
    .filter(level => Number.isFinite(level.price) && Number.isFinite(level.size) && level.size > 0);
  if (!values.length) return null;
  values.sort((a, b) => direction === 'max' ? b.price - a.price : a.price - b.price);
  return values[0];
}

function bookSummary(book) {
  const bids = book?.bids || [];
  const asks = book?.asks || [];
  const bid = bestLevel(bids, 'max');
  const ask = bestLevel(asks, 'min');
  const bidPrice = Number.isFinite(Number(book?.bestBid)) ? Number(book.bestBid) : bid?.price ?? null;
  const askPrice = Number.isFinite(Number(book?.bestAsk)) ? Number(book.bestAsk) : ask?.price ?? null;
  const lastTrade = Number.isFinite(Number(book?.lastTrade)) ? Number(book.lastTrade) : null;
  const midpoint = bidPrice != null && askPrice != null ? (bidPrice + askPrice) / 2 : bidPrice ?? askPrice ?? lastTrade;
  const bidDepth = bids.reduce((sum, x) => sum + (Number(x.size) > 0 ? Number(x.size) : 0), 0);
  const askDepth = asks.reduce((sum, x) => sum + (Number(x.size) > 0 ? Number(x.size) : 0), 0);
  return {
    bid: bidPrice,
    ask: askPrice,
    bidSize: bid?.size ?? 0,
    askSize: ask?.size ?? 0,
    midpoint,
    lastTrade,
    spread: bidPrice != null && askPrice != null ? Math.max(0, askPrice - bidPrice) : null,
    bidDepth,
    askDepth,
    imbalance: bidDepth + askDepth > 0 ? (bidDepth - askDepth) / (bidDepth + askDepth) : null
  };
}

module.exports = { FRAME_SECONDS, parseJsonField, marketSlug, normalizeMarket, bestLevel, bookSummary };
