'use strict';
const test = require('node:test');
const assert = require('node:assert/strict');
const { parseJsonField, marketSlug, normalizeMarket, bookSummary } = require('../lib/markets');

test('marketSlug aligns to 5m and 15m UTC intervals', () => {
  const now = Date.UTC(2026, 11, 11, 18, 17, 42);
  assert.equal(marketSlug('5m', now), 'btc-updown-5m-1797012900');
  assert.equal(marketSlug('15m', now), 'btc-updown-15m-1797012900');
});

test('parseJsonField accepts arrays and JSON strings safely', () => {
  assert.deepEqual(parseJsonField('["Up","Down"]'), ['Up', 'Down']);
  assert.deepEqual(parseJsonField(['Up', 'Down']), ['Up', 'Down']);
  assert.deepEqual(parseJsonField('bad'), []);
});

test('normalizeMarket maps Polymarket Up and Down token IDs', () => {
  const now = Date.now();
  const slug = marketSlug('5m', now);
  const market = normalizeMarket({ slug, outcomes: '["Up","Down"]', clobTokenIds: '["up-token","down-token"]', active: true, closed: false, endDate: new Date(now + 300000).toISOString() }, '5m', slug);
  assert.equal(market.upTokenId, 'up-token');
  assert.equal(market.downTokenId, 'down-token');
  assert.equal(market.timeframe, '5m');
});

test('normalizeMarket rejects malformed or closed markets', () => {
  assert.equal(normalizeMarket({ outcomes: '["Up","Down"]', clobTokenIds: '["1"]' }, '5m'), null);
  assert.equal(normalizeMarket({ outcomes: '["Up","Down"]', clobTokenIds: '["1","2"]', closed: true }, '5m'), null);
});

test('bookSummary calculates best bid, ask, midpoint, spread and depth', () => {
  const result = bookSummary({ bids: [{ price: '0.47', size: '10' }, { price: '0.49', size: '4' }], asks: [{ price: '0.54', size: '5' }, { price: '0.52', size: '2' }] });
  assert.equal(result.bid, 0.49);
  assert.equal(result.ask, 0.52);
  assert.equal(result.midpoint, 0.505);
  assert.ok(Math.abs(result.spread - 0.03) < 1e-10);
  assert.equal(result.bidDepth, 14);
  assert.equal(result.askDepth, 7);
});
