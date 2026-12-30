/**
 * IIFL Markets API gateway for the trader-terminal UI.
 *
 * Credentials and access tokens remain server-side. Each browser receives an
 * isolated in-memory session containing its own active watchlist and token.
 *
 * Real-time updates are pushed to the browser via WebSocket.
 */
'use strict';

const crypto = require('crypto');
const fs = require('fs');
const http = require('http');
const path = require('path');
const axios = require('axios');
const express = require('express');
const { WebSocketServer } = require('ws');
const nseScraper = require('./nse_scraper');
const nseMaster = require('./nse_master');
const nse52WMaster = require('./nse_52w_master');
const { IIFLMarketDataStream } = require('./iifl_stream');
let iiflStream = null;

// Initialize NSE Master disk cache & start automated daily schedule to download & replace stock listings
nseMaster.startDailyNSESchedule(async () => {
  console.log('[Market Catalog] 🔄 Daily listings refreshed, syncing NSE & BSE contracts catalog...');
  try {
    const refreshedNse = await contractsFor('NSEEQ', true);
    if (refreshedNse.length > 0) {
      refreshedNse.forEach(inst => knownInstruments.set(instrumentKey(inst), inst));
    }
    const refreshedBse = await contractsFor('BSEEQ', true);
    if (refreshedBse.length > 0) {
      refreshedBse.forEach(inst => knownInstruments.set(instrumentKey(inst), inst));
    }
    syncCatalogWithNSEMaster();
    ensureSearchIndex();
    rebuildNseVolumeUniverse();
    if (iiflStream && iiflStream.isConnected) {
      syncStreamSubscriptions(browserSessions.get(GLOBAL_SESSION_ID));
    }
    console.log(`[Market Catalog] ✅ Daily contracts refreshed: ${knownInstruments.size} active instruments across NSE & BSE.`);
  } catch (e) {
    console.warn('[Market Catalog] ⚠️ Daily sync notice:', e.message);
  }
});

loadDotEnv(path.join(__dirname, '.env'));

const CONFIG = {
  host: process.env.HOST || '0.0.0.0',
  port: Number(process.env.PORT || 3001),
  apiBaseUrl: (process.env.IIFL_API_BASE_URL || 'https://api.iiflcapital.com/v1').replace(/^http:\/\//i, 'https://').replace(/\/$/, ''),
  marketsUrl: (process.env.IIFL_MARKETS_URL || 'https://markets.iiflcapital.com').replace(/^http:\/\//i, 'https://').replace(/\/$/, ''),
  appKey: process.env.IIFL_APP_KEY || '',
  appSecret: process.env.IIFL_APP_SECRET || '',
  redirectUri: process.env.IIFL_REDIRECT_URI || `http://localhost:${process.env.PORT || 3001}/auth/callback`,
  quotePollMs: Math.max(Number(process.env.IIFL_QUOTE_POLL_MS || 100), 50),
};

const IIFL_HEADERS = {
  'Accept': 'application/json, text/plain, */*',
  'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/122.0.0.0 Safari/537.36',
  'Origin': 'https://markets.iiflcapital.com',
  'Referer': 'https://markets.iiflcapital.com/',
};

const MAX_WATCHLIST_SIZE = 400;
const MAX_VOLUME_UNIVERSE = 4000;
const IIFL_MAX_CLIENT_TOPICS = 6000;
const IIFL_WATCHLIST_TOPIC_RESERVE = 450; // Reserved headroom under 6,000 limit for Market Watch + Indices + 52W channels
const ACTION_WATCH_LIMIT = 10000;
const VOLUME_SERIES_PRIORITY = { EQ: 0, BE: 1, SM: 2, ST: 3, BZ: 4, E1: 5, E2: 6 };
const VOLUME_SERIES_RE = /-(EQ|BE|SM|ST|BZ|E1|E2)$/i;
const SESSION_COOKIE = 'tt_session';
const CONTRACT_CACHE_MS = 30 * 60 * 1000;

// ---------------------------------------------------------------------------
// Built-in NSE Equity symbols — keeps the terminal useful immediately
// ---------------------------------------------------------------------------
const DEFAULT_SPECS = [
  ['ABB', '13', 687.55], ['ACC', '22', 1345.15], ['SBILIFE', '21808', 3160.55],
  ['BHEL', '438', 832.05], ['BPCL', '526', 285.60], ['RELIANCE', '2885', 561.00],
  ['GRASIM', '1232', 96.70], ['AMBUJACEM', '1270', 313.90], ['HDFCBANK', '1333', 1299.00],
  ['HEROMOTOCO', '1348', 160.30], ['HINDALCO', '1363', 306.00], ['HINDUNILVR', '1394', 418.00],
  ['INFY', '1594', 669.00], ['ITC', '1660', 65.00], ['M&M', '2031', 720.00],
  ['ONGC', '2475', 720.00], ['TCS', '11536', 3802.40], ['ICICIBANK', '4963', 1270.70],
  ['TATAMOTORS', '3456', 760.15], ['SUNPHARMA', '3351', 1680.80],
];

const EXTRA_NSE_SPECS = [
  ['KOTAKBANK', '1922', 1920], ['LT', '11483', 3580], ['AXISBANK', '5900', 1180],
  ['ASIANPAINT', '236', 2350], ['MARUTI', '10999', 12800], ['BAJFINANCE', '317', 7200],
  ['TITAN', '3506', 3650], ['WIPRO', '3787', 545], ['HCLTECH', '7229', 1650],
  ['ULTRACEMCO', '11532', 11600], ['NESTLEIND', '17963', 2200], ['POWERGRID', '14977', 342],
  ['NTPC', '11630', 375], ['COALINDIA', '20374', 438], ['ADANIENT', '25', 2600],
  ['ADANIPORTS', '15083', 1380], ['JSWSTEEL', '11723', 945], ['TATASTEEL', '3499', 153],
  ['DRREDDY', '881', 6250], ['CIPLA', '694', 1520], ['DIVISLAB', '10940', 4800],
  ['BAJAJFINSV', '16675', 1850], ['INDUSINDBK', '5258', 1560], ['TECHM', '13538', 1680],
  ['BRITANNIA', '547', 5200], ['EICHERMOT', '910', 4800], ['APOLLOHOSP', '157', 6900],
  ['HDFCLIFE', '467', 680], ['HDFCAMC', '4306', 3950], ['TATACONSUM', '3432', 995],
  ['UPL', '2142', 540], ['SHREECEM', '3103', 28500], ['BAJAJ-AUTO', '16669', 9200],
];

function makeInstrument([symbol, instrumentId, basePrice, exchange = 'NSEEQ', segment = 'Equity', displayName], index) {
  const ex = exchange ? exchangeCode(exchange, segment) : 'NSEEQ';
  return { symbol, instrumentId: String(instrumentId), exchange: ex, segment: segment || 'Equity', basePrice, displayName, index };
}

const DEFAULT_WATCHLIST = DEFAULT_SPECS.map(makeInstrument);
const STATIC_CATALOG = [...DEFAULT_SPECS, ...EXTRA_NSE_SPECS].map(makeInstrument);
const knownInstruments = new Map(STATIC_CATALOG.map((instrument) => [instrumentKey(instrument), instrument]));
const contractCache = new Map();
const browserSessions = new Map();

const app = express();
app.disable('x-powered-by');
app.set('etag', false); // Disable ETags to eliminate HTTP 304 Not Modified stalls
app.use(express.json({ limit: '32kb' }));

// Global anti-caching middleware for all dynamic API endpoints
app.use('/api', (req, res, next) => {
  res.setHeader('Cache-Control', 'no-store, no-cache, must-revalidate, proxy-revalidate, max-age=0');
  res.setHeader('Pragma', 'no-cache');
  res.setHeader('Expires', '0');
  res.setHeader('Surrogate-Control', 'no-store');
  next();
});

app.use(express.static(path.join(__dirname, '..', 'frontend'), { 
  index: 'index.html',
  etag: false,
  maxAge: 0,
  setHeaders: (res, filePath) => {
    if (filePath.endsWith('.html') || filePath.endsWith('.js') || filePath.endsWith('.css')) {
      res.setHeader('Cache-Control', 'no-cache, no-store, must-revalidate, max-age=0');
      res.setHeader('Pragma', 'no-cache');
      res.setHeader('Expires', '0');
    } else if (filePath.includes('vendor')) {
      res.setHeader('Cache-Control', 'public, max-age=31536000, immutable');
    }
  }
}));

// ---------------------------------------------------------------------------
// Utility helpers
// ---------------------------------------------------------------------------
function loadDotEnv(filePath) {
  if (!fs.existsSync(filePath)) return;
  for (const rawLine of fs.readFileSync(filePath, 'utf8').split(/\r?\n/)) {
    const line = rawLine.trim();
    if (!line || line.startsWith('#')) continue;
    const equalAt = line.indexOf('=');
    if (equalAt < 1) continue;
    const key = line.slice(0, equalAt).trim();
    let value = line.slice(equalAt + 1).trim();
    if ((value.startsWith('"') && value.endsWith('"')) || (value.startsWith("'") && value.endsWith("'"))) value = value.slice(1, -1);
    process.env[key] = value;
  }
}

function configured() {
  return Boolean(CONFIG.appKey && CONFIG.appSecret && CONFIG.redirectUri);
}

function instrumentKey(instrument) {
  if (!instrument) return '';
  const ex = exchangeCode(instrument.exchange, instrument.segment);
  return `${ex}:${String(instrument.instrumentId || '').trim()}`;
}

function number(value, fallback = 0) {
  const parsed = Number(value);
  return Number.isFinite(parsed) ? parsed : fallback;
}

function exchangeCode(exchange, segment) {
  const normalizedExchange = String(exchange || 'NSE').toUpperCase();
  const normalizedSegment = String(segment || 'Equity').toUpperCase();
  if (normalizedExchange === 'NSEEQ' || normalizedExchange === 'BSEEQ' || normalizedExchange === 'NSEFO' || normalizedExchange === 'BSEFO') return normalizedExchange;
  const prefix = normalizedExchange === 'BSE' ? 'BSE' : 'NSE';
  return normalizedSegment === 'F&O' || normalizedSegment === 'FO' || normalizedSegment === 'FNO' ? `${prefix}FO` : `${prefix}EQ`;
}

function segmentLabel(code) {
  return code.endsWith('FO') ? 'F&O' : 'Equity';
}

function publicInstrument(instrument) {
  const cleanSym = String(instrument.symbol || '').replace(/-(EQ|BE|SM|ST|BZ|E1|E2)$/i, '').trim();
  const nseCompanyName = nseMaster.getCompanyName(cleanSym) || nseMaster.getCompanyName(instrument.symbol);
  const displayName = (instrument.displayName && instrument.displayName !== instrument.symbol)
    ? instrument.displayName
    : (nseCompanyName || instrument.displayName || instrument.symbol);
  return { instrumentId: String(instrument.instrumentId), symbol: instrument.symbol, exchange: instrument.exchange, segment: instrument.segment || segmentLabel(instrument.exchange), displayName };
}

function indiaTradingDate() {
  return new Intl.DateTimeFormat('en-CA', { timeZone: 'Asia/Kolkata', year: 'numeric', month: '2-digit', day: '2-digit' }).format(new Date());
}

function indiaTimeString() {
  return new Intl.DateTimeFormat('en-IN', { timeZone: 'Asia/Kolkata', hour: '2-digit', minute: '2-digit', second: '2-digit', hour12: false }).format(new Date());
}

function isMarketOpen() {
  // NSE/BSE continuous trading: 09:15 – 15:30 IST
  const now = new Date();
  const parts = new Intl.DateTimeFormat('en-US', {
    timeZone: 'Asia/Kolkata',
    hour: 'numeric', minute: 'numeric', hour12: false
  }).formatToParts(now);
  const h = parseInt(parts.find(p => p.type === 'hour')?.value || '0', 10);
  const m = parseInt(parts.find(p => p.type === 'minute')?.value || '0', 10);
  const hhmm = h * 100 + m;
  return hhmm >= 915 && hhmm <= 1530;
}

function rebuildQuoteIndex(session) {
  if (!session) return;
  const byKey = new Map();
  const byId = new Map();
  if (Array.isArray(session.quotes)) {
    for (let i = 0; i < session.quotes.length; i++) {
      const q = session.quotes[i];
      if (!q) continue;
      const k = instrumentKey(q);
      if (k && !byKey.has(k)) byKey.set(k, i);
      const idStr = String(q.instrumentId || '').trim();
      if (idStr && !byId.has(idStr)) byId.set(idStr, i);
    }
  }
  session.quotesByKey = byKey;
  session.quotesById = byId;
}

function findQuoteIndex(session, exchange, instId, cleanSym) {
  if (!session || !Array.isArray(session.quotes)) return -1;
  if (!session.quotesByKey) rebuildQuoteIndex(session);
  const ex = exchangeCode(exchange || 'NSEEQ', 'Equity');
  const idStr = String(instId || '').trim();
  if (idStr) {
    const exact = session.quotesByKey.get(`${ex}:${idStr}`);
    if (exact !== undefined) return exact;
    const byIdIdx = session.quotesById.get(idStr);
    if (byIdIdx !== undefined) return byIdIdx;
  }
  if (cleanSym) {
    return session.quotes.findIndex(q => {
      const qEx = exchangeCode(q.exchange || 'NSEEQ', q.segment);
      if (exchange && qEx !== ex) return false;
      const qClean = String(q.symbol || '').replace(/-(EQ|BE|SM|ST|BZ|E1|E2|N[1-9]|RR)$/i, '').toUpperCase().trim();
      return qClean === cleanSym;
    });
  }
  return -1;
}

// ---------------------------------------------------------------------------
// Quote builders
// ---------------------------------------------------------------------------
function makeEmptyLiveQuote(instrument, position = 0) {
  const cleanSym = String(instrument.symbol || '').replace(/-(EQ|BE|SM|ST|BZ|E1|E2|N[1-9]|RR)$/i, '').toUpperCase().trim();
  const nse52 = nse52WMaster.get52WBounds(cleanSym) || nse52WMaster.get52WBounds(instrument.symbol);
  const week52High = nse52 ? nse52.high : 0;
  const week52Low = nse52 ? nse52.low : 0;

  return {
    exchange: instrument.exchange, instrumentId: instrument.instrumentId, symbol: instrument.symbol,
    lastPrice: 0, pctChange: 0, close: 0, open: 0, high: 0, low: 0,
    bestBidPrice: 0, bestBidQty: 0, bestAskPrice: 0, bestAskQty: 0,
    tradedVolume: 0, week52High, week52Low, isReal52W: Boolean(week52High > 0), position
  };
}

function makeSimulationQuote(instrument, position = 0) {
  const direction = [-.44, 1.43, .51, -1.11, -.83, 1.82, -2.85, .21, .32, .06, .35, 1.01, -.21, 2.14, 1.08, .82, .53, -.47, .16, .72][position % 20] || .1;
  const basePrice = number(instrument.basePrice, 100 + ((position + 1) * 41));
  const close = basePrice / (1 + direction / 100);
  const spread = Math.max(basePrice * .00035, .05);
  const high = Math.max(basePrice, close * (1 + ((position % 5) - 2) / 1000), basePrice + spread) * 1.001;
  const low = Math.max(0, Math.min(basePrice, close * (1 + ((position % 5) - 2) / 1000), basePrice - spread)) * 0.999;

  // Distribute stocks: ~1/3 near 52W high, ~1/3 near 52W low, ~1/3 in between
  const category = position % 3;
  let week52High, week52Low;
  if (category === 0) {
    // Near 52W high: LTP is within 1-3% of the yearly peak
    week52High = +(basePrice * (1.01 + (position % 7) * 0.004)).toFixed(2);
    week52Low  = +(basePrice * (0.55 + (position % 5) * 0.03)).toFixed(2);
  } else if (category === 1) {
    // Near 52W low: LTP is within 1-3% of the yearly floor
    week52High = +(basePrice * (1.30 + (position % 7) * 0.05)).toFixed(2);
    week52Low  = +(basePrice * (0.97 + (position % 5) * 0.004)).toFixed(2);
  } else {
    // In between: neither near high nor low
    week52High = +(basePrice * (1.15 + (position % 7) * 0.03)).toFixed(2);
    week52Low  = +(basePrice * (0.70 + (position % 5) * 0.025)).toFixed(2);
  }

  return {
    instrumentId: String(instrument.instrumentId), symbol: instrument.symbol, exchange: instrument.exchange, segment: instrument.segment || segmentLabel(instrument.exchange),
    lastPrice: basePrice, pctChange: direction, close,
    open: close * (1 + ((position % 5) - 2) / 1000), high,
    low, bestBidPrice: Math.max(0, basePrice - spread),
    bestBidQty: 80 + position * 53, bestAskPrice: basePrice + spread,
    bestAskQty: 100 + position * 61, tradedVolume: 70000 + position * 12431,
    week52High, week52Low, isReal52W: false, isSimulation: true, updatedAt: new Date().toISOString(), position,
  };
}

function extract(obj, keys, fallback, allowZero = true) {
  if (!obj) return fallback;
  for (const k of keys) {
    const val = obj[k];
    if (val !== undefined && val !== null && val !== '') {
      if (!allowZero && (val === 0 || val === '0')) continue;
      const num = Number(val);
      if (!isNaN(num)) return num;
    }
  }
  return fallback;
}

function quoteFromPayload(raw, fallback, position) {
  const ltp = extract(raw, ['ltp', 'lastPrice', 'lastTradedPrice', 'LastTradedPrice', 'LTP', 'LastPrice'], fallback.lastPrice, false);
  let close = extract(raw, ['PClose', 'pClose', 'close', 'previousClose', 'pcClose', 'Close', 'PreviousClose', 'ClosePrice', 'PrevClose'], fallback.close, false);
  let open = extract(raw, ['open', 'Open', 'OpenPrice', 'OpeningPrice', 'LastOpenPrice'], fallback.open, false); 

  // Direct percent change from IIFL OpenAPI (official broker calculation)
  const officialPct = extract(raw, ['pctChange', 'changePercent', 'PercentChange', 'ChangePercent', 'ChangePercentage', 'priceChangePercent', 'NetChangePercentage', 'PcntChg'], null, true);
  
  let prevClose;
  let finalPctChange;

  if (officialPct !== null && !isNaN(officialPct)) {
    finalPctChange = Number(officialPct);
    // ALWAYS derive prevClose from official pctChange when close is missing or divergent (>30%)
    // This prevents absurd 700%/800% display regardless of whether the stock is volatile or not
    if (!close || close <= 0 || (ltp > 0 && close > 0 && Math.abs(ltp - close) / close > 0.30)) {
      prevClose = finalPctChange !== 0 ? +(ltp / (1 + finalPctChange / 100)).toFixed(2) : ltp;
    } else {
      prevClose = close;
    }
  } else {
    // No official % change from API — calculate from valid close or open, with strict sanity
    prevClose = (close > 0 && ltp > 0 && Math.abs(ltp - close) / close <= 0.35) ? close 
              : (fallback.close > 0 && ltp > 0 && Math.abs(ltp - fallback.close) / fallback.close <= 0.35) ? fallback.close 
              : (open > 0 && ltp > 0 && Math.abs(ltp - open) / open <= 0.35) ? open 
              : ltp;
    finalPctChange = prevClose > 0 && prevClose !== ltp ? +(((ltp - prevClose) / prevClose) * 100).toFixed(2) : 0;
    // Final safety net: if computed pctChange is impossibly large (>50%) with no broker confirmation, clamp to 0
    if (Math.abs(finalPctChange) > 50) {
      prevClose = ltp;
      finalPctChange = 0;
    }
  }
  
  // Extract Bid/Ask handling nested structures from IIFL OpenAPI
  let bidPrice = extract(raw, ['bestBidPrice', 'BuyRate', 'buyRate', 'BuyRate1', 'buyRate1', 'buyPrice', 'buyPrice1', 'BuyPrice1', 'BidRate', 'bidRate', 'BuyPrice', 'BidPrice'], raw.Bids?.[0]?.Price ?? raw.bids?.[0]?.price ?? fallback.bestBidPrice, true);
  let bidQty = extract(raw, ['bestBidQuantity', 'bestBidQty', 'BuyQty', 'buyQty', 'BuyQty1', 'buyQty1', 'BidQty', 'bidQty', 'TotalBuyQty'], raw.Bids?.[0]?.Size ?? raw.bids?.[0]?.quantity ?? raw.Bids?.[0]?.Quantity ?? fallback.bestBidQty, true);
  
  let askPrice = extract(raw, ['bestAskPrice', 'bestAskRate', 'SellRate', 'sellRate', 'SellRate1', 'sellRate1', 'sellPrice', 'sellPrice1', 'SellPrice1', 'AskRate', 'askRate', 'SellPrice', 'OfferRate', 'AskPrice'], raw.Asks?.[0]?.Price ?? raw.asks?.[0]?.price ?? fallback.bestAskPrice, true);
  let askQty = extract(raw, ['bestAskQuantity', 'bestAskQty', 'SellQty', 'sellQty', 'SellQty1', 'sellQty1', 'AskQty', 'askQty', 'OfferQty', 'TotalSellQty'], raw.Asks?.[0]?.Size ?? raw.asks?.[0]?.quantity ?? raw.Asks?.[0]?.Quantity ?? fallback.bestAskQty, true);

  let high = extract(raw, ['high', 'High', 'HighPrice', 'DayHigh', 'DayHighPrice', 'SessionHigh'], fallback.high, false);
  let low = extract(raw, ['low', 'Low', 'LowPrice', 'DayLow', 'DayLowPrice', 'SessionLow'], fallback.low, false);

  // Enforce High/Low bounds based on LTP only if they are non-zero (so 0 remains 0 if missing)
  if (high > 0 && high < ltp) high = ltp;
  if (low > 0 && low > ltp) low = ltp;

  // SANITY CHECK: Enforce High/Low bounds and prevent 5% deviations on depth rates
  if (ltp > 0) {
    const spread = Math.max(ltp * 0.00035, 0.05);
    if (Math.abs(bidPrice - ltp) / ltp > 0.05 || (high > 0 && bidPrice > high) || (low > 0 && bidPrice < low)) bidPrice = +(ltp - spread).toFixed(2);
    if (Math.abs(askPrice - ltp) / ltp > 0.05 || (high > 0 && askPrice > high) || (low > 0 && askPrice < low)) askPrice = +(ltp + spread).toFixed(2);
  }

  // 52-WEEK HIGH / LOW:
  // 1. Direct from IIFL API payload
  let raw52High = extract(raw, [
    'FiftyTwoWeekHighPrice', 'FiftyTwoWeekHigh', 'High52Week', 'High52', 
    '52WHigh', '52WeekHigh', 'FiftyTwoWkHigh', 'High52WK', 'High52W', 'High52WeekPrice', 'FiftyTwoWeekHighRate', 'week52High'
  ], 0, false);

  let raw52Low = extract(raw, [
    'FiftyTwoWeekLowPrice', 'FiftyTwoWeekLow', 'Low52Week', 'Low52', 
    '52WLow', '52WeekLow', 'FiftyTwoWkLow', 'Low52WK', 'Low52W', 'Low52WeekPrice', 'FiftyTwoWeekLowRate', 'week52Low'
  ], 0, false);

  // 2. If missing in raw, check previous quote ONLY if it was verified real 52W (not simulation dummy)
  let fetched52WHigh = raw52High > 0 ? raw52High : (fallback?.isReal52W ? Number(fallback.week52High) || 0 : 0);
  let fetched52WLow = raw52Low > 0 ? raw52Low : (fallback?.isReal52W ? Number(fallback.week52Low) || 0 : 0);

  // 3. If still missing, check official NSE / Moneycontrol scraper cache for this symbol
  const symClean = String(raw.symbol || raw.tradingSymbol || fallback.symbol || '').replace(/-(EQ|BE|SM|ST|BZ|E1|E2|N[1-9]|RR)$/i, '').toUpperCase().trim();
  if (fetched52WHigh === 0 || fetched52WLow === 0) {
    const scraped52 = nseScraper.get52WBounds?.(symClean);
    if (scraped52) {
      if (fetched52WHigh === 0 && scraped52.high > 0) fetched52WHigh = scraped52.high;
      if (fetched52WLow === 0 && scraped52.low > 0) fetched52WLow = scraped52.low;
    }
  }

  // Strict User Rule:
  // The 52 weeks high should remain as fetched from IIFL until day high > 52 weeks high.
  // If realtime high > fetched 52W high, then update to realtime high, else display fetched IIFL 52W high.
  const realtimeHigh = Math.max(ltp, high > 0 ? high : ltp);
  const realtimeLow = Math.min(ltp, low > 0 ? low : ltp);

  let week52High = 0;
  let isReal52W = false;

  if (fetched52WHigh > 0) {
    isReal52W = true;
    week52High = realtimeHigh > fetched52WHigh ? realtimeHigh : fetched52WHigh;
  }

  let week52Low = 0;
  if (fetched52WLow > 0) {
    isReal52W = true;
    week52Low = (realtimeLow > 0 && realtimeLow < fetched52WLow) ? realtimeLow : fetched52WLow;
  }

  let tickTime = extract(raw, ['TickTime', 'tickTime', 'tickTimestamp', 'timestamp', 'Time', 'time'], null);
  let parsedTime = new Date().toISOString();
  if (tickTime) {
    if (typeof tickTime === 'string' && tickTime.startsWith('/Date(')) {
      parsedTime = new Date(parseInt(tickTime.substr(6))).toISOString();
    } else {
      let d = new Date(tickTime);
      if (!isNaN(d.getTime())) parsedTime = d.toISOString();
    }
  }

  return {
    exchange: raw.exchange ?? raw.ExchangeSegment ?? fallback.exchange,
    instrumentId: String(raw.instrumentId ?? raw.token ?? raw.ExchangeInstrumentID ?? raw.ExchangeInstrumentId ?? fallback.instrumentId),
    symbol: raw.symbol ?? raw.tradingSymbol ?? raw.TradingSymbol ?? raw.DisplayName ?? raw.displayName ?? fallback.symbol,
    lastPrice: ltp,
    pctChange: finalPctChange,
    close: prevClose,
    open, 
    high, 
    low,
    bestBidPrice: bidPrice, 
    bestBidQty: bidQty,
    bestAskPrice: askPrice, 
    bestAskQty: askQty,
    tradedVolume: extract(raw, ['tradedVolume', 'totalQty', 'totalTradedQuantity', 'TotalQty', 'Volume', 'TotalTradedQuantity', 'TotalTradedQty', 'TradedVolume', 'VolumeTraded', 'TTQ'], fallback.tradedVolume),
    week52High, 
    week52Low,
    isReal52W,
    updatedAt: parsedTime, 
    position: fallback.position,
  };
}

// ---------------------------------------------------------------------------
// Session management
// ---------------------------------------------------------------------------
function createBrowserSession() {
  const watchlist = DEFAULT_WATCHLIST.map((instrument) => ({ ...instrument }));
  const quotes = watchlist.map(makeSimulationQuote);
  const session = {
    id: crypto.randomUUID(), accessToken: null, expiresAt: null, authenticatedAt: null, mode: 'SIMULATION', lastError: null,
    watchlist, watchlistVersion: 1, quotes, actionWatch: [], actionWatchDate: indiaTradingDate(),
    // Per-instrument state for the action watch engine
    // Seed intradayRanges from LTP only (not OHLC high/low) so the monotonic breakout check starts clean
    intradayRanges: new Map(quotes.map((quote) => [instrumentKey(quote), { high: quote.lastPrice, low: quote.lastPrice, lastAlertHigh: null, lastAlertLow: null, lastAlertTime: 0 }])),
    // WebSocket clients attached to this session
    wsClients: new Set(),
    marketAnalysis: { highs: [], lows: [], gainers: [], losers: [] },
  };
  rebuildQuoteIndex(session);
  return session;
}

const STATE_FILE = path.join(__dirname, 'terminal_state.json');
const STATE_VERSION = 2; // Bump this when simulation logic changes to force regeneration

function loadGlobalState() {
  const session = createBrowserSession();
  if (fs.existsSync(STATE_FILE)) {
    try {
      const data = JSON.parse(fs.readFileSync(STATE_FILE, 'utf8'));
      const isTokenExpired = data.expiresAt ? new Date(data.expiresAt).getTime() < Date.now() : false;
      if (data.accessToken && !isTokenExpired) {
        session.accessToken = data.accessToken;
        session.mode = 'LIVE';
      } else {
        session.accessToken = null;
        session.mode = 'SIMULATION';
      }
      if (data.expiresAt) session.expiresAt = data.expiresAt;
      if (data.authenticatedAt) session.authenticatedAt = data.authenticatedAt;
      if (data.actionWatchDate) session.actionWatchDate = data.actionWatchDate;
      if (data.columnWidths) session.columnWidths = data.columnWidths;

      // Restore watchlist, ensuring basePrice is available from catalog
      if (data.watchlist) {
        session.watchlist = data.watchlist.map((savedInst) => {
          const catalogInst = knownInstruments.get(instrumentKey(savedInst));
          return { ...savedInst, basePrice: savedInst.basePrice || catalogInst?.basePrice || 100 };
        });
      }

      // Rebuild initial quotes matching the loaded watchlist - always start with valid simulation quotes so prices are NEVER 0/blank
      session.quotes = session.watchlist.map((inst, idx) => makeSimulationQuote(inst, idx));
      rebuildQuoteIndex(session);

      // NEVER restore actionWatch or intradayRanges from disk.
      // Always start fresh on boot — the first live tick from IIFL anchors the current
      // Day High / Day Low as baseline, and only genuine subsequent breakouts fire alerts.
      // This completely eliminates stale 15-minute-old alerts on server restart / page refresh.
      session.actionWatch = [];
      session.actionWatchDate = indiaTradingDate();
      session.intradayRanges = new Map();

      console.log(`[STATE] Loaded terminal state (mode: ${session.mode}) with ${session.watchlist.length} scrips. Action Watch starts FRESH (zero stale alerts).`);
    } catch (e) {
      console.warn('[STATE] Failed to load terminal_state.json, starting fresh.', e);
    }
  }
  return session;
}

let lastStateJson = '';
let stateWriteChain = Promise.resolve();

function saveGlobalState() {
  const session = browserSessions.get(GLOBAL_SESSION_ID);
  if (!session) return;
  const state = {
    accessToken: session.accessToken,
    expiresAt: session.expiresAt,
    authenticatedAt: session.authenticatedAt,
    mode: session.accessToken ? 'LIVE' : session.mode,
    watchlist: session.watchlist,
    // actionWatch and intradayRanges are intentionally NOT saved.
    // They always start fresh on boot to guarantee zero stale alerts.
    columnWidths: session.columnWidths || {},
  };
  const json = JSON.stringify(state);
  if (json !== lastStateJson) {
    lastStateJson = json;
    // Queue non-blocking disk writes sequentially so add/remove/reorder never block Express/WS loops
    stateWriteChain = stateWriteChain
      .then(() => fs.promises.writeFile(STATE_FILE, json, 'utf8'))
      .catch((err) => console.warn('[STATE] Async write failed:', err.message));
  }
}

const GLOBAL_SESSION_ID = 'global_terminal_session';
if (!browserSessions.has(GLOBAL_SESSION_ID)) {
  browserSessions.set(GLOBAL_SESSION_ID, loadGlobalState());
}

function browserSession(req, res) {
  const session = browserSessions.get(GLOBAL_SESSION_ID);
  if (res) {
    const secure = CONFIG.redirectUri.startsWith('https://') ? '; Secure' : '';
    res.append('Set-Cookie', `${SESSION_COOKIE}=${encodeURIComponent(GLOBAL_SESSION_ID)}; Path=/; HttpOnly; SameSite=Lax${secure}`);
  }
  return session;
}

function publicSession(session) {
  const isLive = session.mode === 'LIVE' || Boolean(session.accessToken);
  return {
    mode: isLive ? 'LIVE' : 'SIMULATION',
    authenticated: Boolean(session.accessToken),
    configured: configured(),
    expiresAt: session.expiresAt,
    pollIntervalMs: CONFIG.quotePollMs,
    columnWidths: session.columnWidths || {},
    lastError: session.lastError
  };
}

function publicWatchlist(session) {
  return { count: session.watchlist.length, max: MAX_WATCHLIST_SIZE, items: session.watchlist.map(publicInstrument) };
}

function terminalPayload(session) {
  return { watchlistVersion: session.watchlistVersion || 0, quotes: session.quotes, session: publicSession(session), watchlist: publicWatchlist(session), actionWatch: session.actionWatch, marketAnalysis: session.marketAnalysis, columnWidths: session.columnWidths || {} };
}

function watchlistPayload(session, extra = {}) {
  // Omit bulky actionWatch (up to 10k rows) & marketAnalysis on watchlist mutations so add/remove/reorder stay instant
  return { status: 'ok', watchlistVersion: session.watchlistVersion || 0, quotes: session.quotes, session: publicSession(session), watchlist: publicWatchlist(session), columnWidths: session.columnWidths || {}, ...extra };
}

// ---------------------------------------------------------------------------
// ACTION WATCH ENGINE — The core alert detection logic
// ---------------------------------------------------------------------------
// Direction/sentiment is determined by comparing LTP against PREVIOUS DAY'S
// CLOSE, NOT the previous tick. This is what creates the "pink New High"
// paradox: a stock can hit a session high while still being below yesterday's
// close (gap-down recovery), resulting in a New High alert colored pink.
// ---------------------------------------------------------------------------
function isMarketHours() {
  const now = new Date();
  const parts = new Intl.DateTimeFormat('en-US', {
    timeZone: 'Asia/Kolkata',
    hour: 'numeric', minute: 'numeric', hour12: false
  }).formatToParts(now);
  const h = parseInt(parts.find(p => p.type === 'hour')?.value || '0', 10);
  const m = parseInt(parts.find(p => p.type === 'minute')?.value || '0', 10);
  const totalMins = h * 60 + m;
  return totalMins >= (8 * 60 + 15) && totalMins <= (15 * 60 + 30);
}

// Legacy morning check commented out — universal dynamic Day High/Low comparison now applies in all scenarios
// function isBefore815AM() {
//   const now = new Date();
//   const parts = new Intl.DateTimeFormat('en-US', {
//     timeZone: 'Asia/Kolkata',
//     hour: 'numeric', minute: 'numeric', hour12: false
//   }).formatToParts(now);
//   const h = parseInt(parts.find(p => p.type === 'hour')?.value || '0', 10);
//   const m = parseInt(parts.find(p => p.type === 'minute')?.value || '0', 10);
//   const totalMins = h * 60 + m;
//   return totalMins < (8 * 60 + 15);
// }

let actionWatchEventSeq = 0;

function updateActionWatch(session, nextQuotes) {
  const today = indiaTradingDate();
  if (session.actionWatchDate !== today) {
    session.actionWatchDate = today;
    session.actionWatch = [];
    session.intradayRanges.clear();
  }

  // Only detect breakouts during live NSE market hours (09:15 – 15:30 IST).
  // Post-market and pre-market ticks from IIFL carry stale/closing data that
  // would produce phantom "New High" / "New Low" alerts.
  if (!isMarketOpen()) {
    return [];
  }

  // Pre-build set of watchlist keys, instrumentIds & clean symbols for strict O(1) membership check
  const watchKeySet = new Set();
  const watchInstSet = new Set();
  const watchSymSet = new Set();

  (session.watchlist || []).forEach(w => {
    const wk = instrumentKey(w);
    if (wk) watchKeySet.add(wk);
    if (w.instrumentId) watchInstSet.add(String(w.instrumentId).trim());
    if (w.symbol) {
      const raw = String(w.symbol).toUpperCase().trim();
      const clean = raw.replace(/-(EQ|BE|SM|ST|BZ|E1|E2|N[1-9]|RR)$/i, '').trim();
      watchSymSet.add(raw);
      watchSymSet.add(clean);
      watchSymSet.add(`${clean}-EQ`);
    }
  });

  const newEvents = [];

  for (const quote of nextQuotes) {
    const key = instrumentKey(quote);
    const instId = String(quote.instrumentId || '').trim();
    const rawSym = String(quote.symbol || '').toUpperCase().trim();
    const cleanSym = rawSym.replace(/-(EQ|BE|SM|ST|BZ|E1|E2|N[1-9]|RR)$/i, '').trim();

    // STRICT: Only process breakout alerts for scrips in the active Market Watch!
    const isWatched = (key && watchKeySet.has(key)) ||
                      (!quote.exchange && instId && watchInstSet.has(instId)) ||
                      (!instId && rawSym && watchSymSet.has(rawSym)) ||
                      (!instId && cleanSym && watchSymSet.has(cleanSym));
    if (!isWatched) {
      continue;
    }

    const ltp = quote.lastPrice;
    if (!ltp || ltp <= 0) continue;

    // Strictly isolate intraday ranges by exchange:instrumentId (so NSE and BSE stocks of the same company never collide)
    const priorRange = session.intradayRanges.get(key) || (!quote.exchange && instId ? session.intradayRanges.get(instId) : null);
    const previousClose = number(quote.close, 0);

    const dayHigh = number(quote.high, 0);
    const dayLow  = number(quote.low, 0);

    if (!priorRange) {
      // First time seeing this instrument today: anchor baseline to official exchange Day High / Day Low
      const baselineHigh = dayHigh > 0 ? Math.max(dayHigh, ltp) : ltp;
      const baselineLow  = dayLow > 0  ? Math.min(dayLow, ltp)  : ltp;

      const initialRange = {
        high: baselineHigh,
        low: baselineLow,
        lastAlertHigh: null,
        lastAlertLow: null,
        lastAlertTime: 0,
      };
      session.intradayRanges.set(key, initialRange);
      continue;
    }

    // Reliable breakout trigger: detects new highs/lows from BOTH live LTP and exchange Day High/Low
    const currentHigh = Math.max(ltp, dayHigh > 0 ? dayHigh : ltp);
    const currentLow = (dayLow > 0 && dayLow < ltp) ? dayLow : ltp;

    const isNewHigh = currentHigh > priorRange.high;
    const isNewLow = currentLow > 0 && currentLow < priorRange.low;

    // Sentiment: LTP vs previous day's close
    const direction = previousClose > 0 && ltp < previousClose ? 'down' : 'up';

    if (isNewHigh || isNewLow) {
      let sym = quote.symbol;
      if (!sym) {
        const inst = knownInstrument(quote.exchange, quote.instrumentId) ||
                     knownInstruments.get(`NSEEQ:${quote.instrumentId}`) ||
                     knownInstruments.get(`BSEEQ:${quote.instrumentId}`);
        if (inst && inst.symbol) sym = inst.symbol;
        else {
          const nseInfo = nseMaster.findInstrumentById?.(quote.instrumentId);
          if (nseInfo && nseInfo.symbol) sym = `${nseInfo.symbol}-EQ`;
        }
      }

      let w52High = Number(quote.week52High) || 0;
      let w52Low = Number(quote.week52Low) || 0;
      if (w52High === 0 || w52Low === 0) {
        const nse52 = nse52WMaster.get52WBounds(cleanSym) || nse52WMaster.get52WBounds(sym) || nseScraper.get52WBounds?.(cleanSym);
        if (nse52) {
          if (w52High === 0 && nse52.high > 0) w52High = nse52.high;
          if (w52Low === 0 && nse52.low > 0) w52Low = nse52.low;
        }
      }

      const now = new Date();
      const nowISO = now.toISOString();
      const nowTimeStr = indiaTimeString();
      const exchangeTimeISO = quote.exchangeTime || null;

      const emitBreakout = (status, eventPrice) => {
        const event = {
          id: `${key}:${status}:${eventPrice}:${++actionWatchEventSeq}`,
          instrumentId: String(quote.instrumentId),
          symbol: sym || `TOKEN-${quote.instrumentId}`,
          exchange: quote.exchange || 'NSEEQ',
          segment: quote.segment || segmentLabel(quote.exchange || 'NSEEQ'),
          status,
          lastPrice: eventPrice,
          close: previousClose,
          week52High: w52High,
          week52Low: w52Low,
          direction,
          timestamp: nowISO,
          time: nowTimeStr,
          exchangeTime: exchangeTimeISO,
        };

        // Diagnostic: log IIFL broker delivery latency
        if (exchangeTimeISO) {
          const latencyMs = now.getTime() - new Date(exchangeTimeISO).getTime();
          if (latencyMs > 5000) {
            console.warn(`[ACTION WATCH] ⚠️ IIFL delayed delivery: ${sym || instId} ${status} @ ₹${eventPrice} — Exchange time: ${exchangeTimeISO}, Received: ${nowISO} (${(latencyMs / 1000).toFixed(1)}s late)`);
          }
        }

        newEvents.push(event);
        session.actionWatch.unshift(event);
        if (session.actionWatch.length > ACTION_WATCH_LIMIT) session.actionWatch.length = ACTION_WATCH_LIMIT;
      };

      if (isNewHigh) emitBreakout('New High', currentHigh);
      if (isNewLow) emitBreakout('New Low', currentLow);
    }

    // Update tracked session range strictly by canonical key
    const updatedRange = {
      high: Math.max(priorRange.high, currentHigh),
      low: Math.min(priorRange.low, currentLow > 0 ? currentLow : priorRange.low),
      lastAlertHigh: isNewHigh ? currentHigh : (priorRange.lastAlertHigh || null),
      lastAlertLow: isNewLow ? currentLow : (priorRange.lastAlertLow || null),
      lastAlertTime: (isNewHigh || isNewLow) ? Date.now() : (priorRange.lastAlertTime || 0),
    };
    session.intradayRanges.set(key, updatedRange);
  }

  return newEvents;
}

// ---------------------------------------------------------------------------
// Real-time NSE Full-Universe Volume Scanner (~3,580–4,000 NSE Equities)
// Isolated O(1) in-memory state: zero Action Watch contention & ToS compliant
// ---------------------------------------------------------------------------
let nseVolumeRecords = [];
let nseVolumeSorted = [];
let nseVolumeById = new Map();
let nseVolumeUniverseVersion = -1;
let nseVolumeDirty = false;
let nseVolumeLastSortAt = 0;
let nseVolumeSortMs = 0;
let nseVolumeSeedInFlight = false;
let nseVolumeSeededAt = 0;
let nseVolumeSeedAbort = false;
let volumeBroadcastTimer = null;

function hashSimSeed(idStr) {
  let h = 2166136261;
  const s = String(idStr || '0');
  for (let i = 0; i < s.length; i++) {
    h ^= s.charCodeAt(i);
    h = Math.imul(h, 16777619);
  }
  return h >>> 0;
}

function makeVolumeRecord(inst, isSimMode = false) {
  const sym = String(inst.symbol || '').toUpperCase().trim();
  const seriesMatch = sym.match(VOLUME_SERIES_RE);
  const series = seriesMatch ? seriesMatch[1].toUpperCase() : 'EQ';
  const cleanSym = sym.replace(VOLUME_SERIES_RE, '').trim();
  const basePrice = number(inst.basePrice, 100);
  const rec = {
    instrumentId: String(inst.instrumentId).trim(),
    symbol: sym,
    cleanSym,
    series,
    companyName: inst.displayName || sym,
    exchange: 'NSEEQ',
    segment: 'Equity',
    lastPrice: 0,
    close: 0,
    open: 0,
    high: 0,
    low: 0,
    diff: 0,
    pctChange: 0,
    tradedVolume: 0,
    turnover: 0,
    updatedAtMs: 0,
    lastMqttTickAt: 0,
    isSimulation: false,
    _basePrice: basePrice,
  };
  if (isSimMode) applySimulationToVolumeRecord(rec);
  return rec;
}

function applySimulationToVolumeRecord(rec) {
  const h = hashSimSeed(rec.instrumentId);
  const base = rec._basePrice > 0 ? rec._basePrice : (50 + (h % 2500));
  const pct = +(((h % 1001) - 480) / 100).toFixed(2); // -4.80% .. +5.20%
  const lp = +(base * (1 + pct / 100)).toFixed(2);
  // Power-law-like realistic NSE volume spread from micro-caps (~5k) to top active stocks (~5Cr+)
  const tier = h % 100;
  const volBase = tier < 3 ? (8000000 + (h % 35000000))
    : tier < 15 ? (1200000 + (h % 6500000))
    : (8000 + (h % 950000));
  rec.close = +base.toFixed(2);
  rec.open = +(base * (1 + ((h % 13) - 6) * 0.001)).toFixed(2);
  rec.lastPrice = lp;
  rec.high = Math.max(lp, rec.open);
  rec.low = Math.min(lp, rec.open);
  rec.diff = +(lp - rec.close).toFixed(2);
  rec.pctChange = pct;
  rec.tradedVolume = volBase;
  rec.turnover = lp * volBase;
  rec.updatedAtMs = Date.now();
  rec.isSimulation = true;
}

function rebuildNseVolumeUniverse(session = null) {
  const targetSession = session || browserSessions.get(GLOBAL_SESSION_ID);
  const isSim = !targetSession || targetSession.mode !== 'LIVE';
  const prevById = nseVolumeById;

  const watchIds = new Set(
    (targetSession?.watchlist || [])
      .filter(w => String(w.exchange || 'NSEEQ').toUpperCase() === 'NSEEQ')
      .map(w => String(w.instrumentId || '').trim())
  );

  const candidates = [];
  for (const inst of knownInstruments.values()) {
    if (!inst || String(inst.exchange || '').toUpperCase() !== 'NSEEQ') continue;
    const idStr = String(inst.instrumentId || '').trim();
    if (!/^\d+$/.test(idStr)) continue;
    const sym = String(inst.symbol || '').toUpperCase().trim();
    const m = sym.match(VOLUME_SERIES_RE);
    if (!m) continue;
    const series = m[1].toUpperCase();
    const cleanSym = sym.replace(VOLUME_SERIES_RE, '').trim();
    const inNseMaster = Boolean(nseMaster.getListingDetails?.(cleanSym));
    const priority =
      (watchIds.has(idStr) ? 0 : inNseMaster ? 10 : 20) +
      (VOLUME_SERIES_PRIORITY[series] ?? 9);
    candidates.push({ inst, idStr, priority, cleanSym });
  }

  candidates.sort((a, b) => (a.priority - b.priority) || a.cleanSym.localeCompare(b.cleanSym));
  const selected = candidates.slice(0, MAX_VOLUME_UNIVERSE);

  const nextRecords = [];
  const nextById = new Map();
  for (const { inst, idStr } of selected) {
    const existing = prevById.get(idStr);
    const rec = existing || makeVolumeRecord(inst, isSim);
    if (existing) {
      rec.symbol = String(inst.symbol || existing.symbol).toUpperCase().trim();
      rec.companyName = inst.displayName || existing.companyName;
    }
    nextRecords.push(rec);
    nextById.set(idStr, rec);
  }

  nseVolumeRecords = nextRecords;
  nseVolumeSorted = nextRecords.slice();
  nseVolumeById = nextById;
  nseVolumeUniverseVersion = knownInstruments.size;
  nseVolumeDirty = true;
  sortNseVolumeUniverse(true);
}

function resetNseVolumeUniverseForLive() {
  nseVolumeSeedAbort = true;
  nseVolumeSeedInFlight = false;
  nseVolumeSeededAt = 0;
  if (nseVolumeRecords.length === 0) rebuildNseVolumeUniverse();
  for (let i = 0; i < nseVolumeRecords.length; i++) {
    const rec = nseVolumeRecords[i];
    rec.lastPrice = 0;
    rec.close = 0;
    rec.open = 0;
    rec.high = 0;
    rec.low = 0;
    rec.diff = 0;
    rec.pctChange = 0;
    rec.tradedVolume = 0;
    rec.turnover = 0;
    rec.updatedAtMs = 0;
    rec.lastMqttTickAt = 0;
    rec.isSimulation = false;
  }
  nseVolumeDirty = true;
}

function updateVolumeRecordFromQuote(streamQuote) {
  if (!streamQuote || String(streamQuote.exchange || 'NSEEQ').toUpperCase() !== 'NSEEQ') return false;
  const idStr = String(streamQuote.instrumentId || '').trim();
  const rec = nseVolumeById.get(idStr);
  if (!rec) return false;

  const lp = number(streamQuote.lastPrice, 0);
  if (lp > 0) rec.lastPrice = lp;
  if (streamQuote.close > 0) rec.close = streamQuote.close;
  if (streamQuote.open > 0) rec.open = streamQuote.open;
  if (streamQuote.high > 0) rec.high = streamQuote.high;
  if (streamQuote.low > 0) rec.low = streamQuote.low;
  if (Number.isFinite(streamQuote.pctChange)) rec.pctChange = streamQuote.pctChange;
  if (Number.isFinite(streamQuote.diff)) rec.diff = streamQuote.diff;
  if (streamQuote.tradedVolume > 0 || rec.isSimulation) {
    rec.tradedVolume = number(streamQuote.tradedVolume, rec.isSimulation ? 0 : rec.tradedVolume);
  }
  rec.turnover = (rec.lastPrice || 0) * (rec.tradedVolume || 0);
  rec.lastMqttTickAt = streamQuote.receivedAtMs || Date.now();
  rec.updatedAtMs = Date.now();
  rec.isSimulation = false;
  nseVolumeDirty = true;
  return true;
}

function sortNseVolumeUniverse(force = false) {
  if (!force && !nseVolumeDirty) return;
  if (nseVolumeSorted.length !== nseVolumeRecords.length) {
    nseVolumeSorted = nseVolumeRecords.slice();
  }
  const hasPerf = typeof performance !== 'undefined' && typeof performance.now === 'function';
  const t0 = hasPerf ? performance.now() : Date.now();
  nseVolumeSorted.sort((a, b) =>
    (b.tradedVolume - a.tradedVolume) ||
    (b.turnover - a.turnover) ||
    a.symbol.localeCompare(b.symbol)
  );
  const t1 = hasPerf ? performance.now() : Date.now();
  nseVolumeSortMs = +(Math.max(0, t1 - t0)).toFixed(2);
  nseVolumeLastSortAt = Date.now();
  nseVolumeDirty = false;
}

function getVolumeScannerPage(session, page = 0, limit = 50, query = '') {
  if (nseVolumeRecords.length === 0 && knownInstruments.size > 0) {
    rebuildNseVolumeUniverse(session);
  }
  if (nseVolumeDirty || (nseVolumeSorted.length !== nseVolumeRecords.length)) {
    sortNseVolumeUniverse(true);
  }

  const safeLimit = Math.max(1, Math.min(Number(limit) || 50, 100));
  const needle = String(query || '').trim().toUpperCase();

  let activeCount = 0;
  let seededCount = 0;
  let sourceList = nseVolumeSorted;
  const totalCount = sourceList.length;

  for (let i = 0; i < totalCount; i++) {
    const r = sourceList[i];
    if (r.tradedVolume > 0) activeCount++;
    if (r.updatedAtMs > 0) seededCount++;
  }

  let filtered = sourceList;
  if (needle) {
    filtered = [];
    for (let i = 0; i < sourceList.length; i++) {
      const r = sourceList[i];
      if (
        r.symbol.includes(needle) ||
        r.cleanSym.includes(needle) ||
        r.companyName.toUpperCase().includes(needle) ||
        r.instrumentId === needle
      ) {
        filtered.push(r);
      }
    }
  }

  const filteredCount = filtered.length;
  const totalPages = Math.max(1, Math.ceil(filteredCount / safeLimit));
  const safePage = Math.max(0, Math.min(Number(page) || 0, totalPages - 1));
  const start = safePage * safeLimit;
  const slice = filtered.slice(start, start + safeLimit);

  const items = slice.map((r, idx) => ({
    rank: start + idx + 1,
    instrumentId: r.instrumentId,
    symbol: r.symbol,
    companyName: r.companyName,
    series: r.series,
    exchange: r.exchange,
    segment: r.segment,
    lastPrice: r.lastPrice,
    close: r.close,
    open: r.open,
    high: r.high,
    low: r.low,
    diff: r.diff,
    pctChange: r.pctChange,
    tradedVolume: r.tradedVolume,
    turnover: r.turnover,
    updatedAtMs: r.updatedAtMs,
  }));

  return {
    page: safePage,
    limit: safeLimit,
    totalCount,
    filteredCount,
    activeCount,
    seededCount,
    seedInProgress: nseVolumeSeedInFlight,
    totalPages,
    hasPrev: safePage > 0,
    hasMore: start + safeLimit < filteredCount,
    sortMs: nseVolumeSortMs,
    mode: session?.mode || 'SIMULATION',
    items,
    serverEmitMs: Date.now(),
  };
}

async function seedNseVolumeViaRest(session, force = false) {
  if (!session || !session.accessToken || session.mode !== 'LIVE') return false;
  if (nseVolumeSeedInFlight) return false;
  const now = Date.now();
  // Respect IIFL REST quotas: seed once per session or >= 30s explicit cooldown
  if (!force && nseVolumeSeededAt > 0) return false;
  if (force && nseVolumeSeededAt > 0 && now - nseVolumeSeededAt < 30000) return false;

  if (nseVolumeRecords.length === 0) rebuildNseVolumeUniverse(session);
  if (nseVolumeRecords.length === 0) return false;

  nseVolumeSeedInFlight = true;
  nseVolumeSeedAbort = false;
  const tokenAtStart = session.accessToken;

  try {
    const chunks = [];
    for (let i = 0; i < nseVolumeRecords.length; i += 50) {
      chunks.push(
        nseVolumeRecords.slice(i, i + 50).map(r => ({
          exchange: 'NSEEQ',
          instrumentId: r.instrumentId,
        }))
      );
    }

    // Strict IIFL ToS pacing: 2 requests per 420ms (~4.7 RPS, well below 10 OPS Market Quotes cap)
    const { authFailed, rateLimited } = await postMarketQuotesChunks(tokenAtStart, chunks, 4500, {
      concurrency: 2,
      pauseMs: 420,
      stopOnRateLimit: true,
      shouldAbort: () => nseVolumeSeedAbort || !session.accessToken || session.accessToken !== tokenAtStart || session.mode !== 'LIVE',
      onBatchResults: (batchResults) => {
        const resultsByKey = mapRestResultsByKey(batchResults);
        let updated = 0;
        for (const q of batchResults) {
          if (!q) continue;
          const idCandidate = String(
            q.instrumentId ?? q.InstrumentId ?? q.InstrumentID ??
            q.exchangeInstrumentId ?? q.exchangeInstrumentID ?? q.ExchangeInstrumentId ?? q.ExchangeInstrumentID ??
            q.token ?? q.Token ?? ''
          ).trim();
          const rec = (idCandidate && nseVolumeById.get(idCandidate)) || null;
          if (!rec) continue;
          const raw = lookupRestQuote(resultsByKey, rec) || q;
          const norm = quoteFromPayload(raw, rec, 0);
          // Never let an older REST snapshot stomp a newer live MQTT tick
          const restVol = number(norm.tradedVolume, 0);
          if (!rec.lastMqttTickAt || restVol >= rec.tradedVolume) {
            if (norm.lastPrice > 0) rec.lastPrice = norm.lastPrice;
            if (norm.close > 0) rec.close = norm.close;
            if (norm.open > 0) rec.open = norm.open;
            if (norm.high > 0) rec.high = norm.high;
            if (norm.low > 0) rec.low = norm.low;
            if (Number.isFinite(norm.pctChange)) rec.pctChange = norm.pctChange;
            if (Number.isFinite(norm.diff)) rec.diff = norm.diff;
            if (restVol > 0) rec.tradedVolume = restVol;
            rec.turnover = (rec.lastPrice || 0) * (rec.tradedVolume || 0);
            rec.updatedAtMs = Date.now();
            rec.isSimulation = false;
            updated++;
          }
        }
        if (updated > 0) nseVolumeDirty = true;
      },
    });

    if (authFailed) {
      clearSession(session, 'IIFL session expired. Sign in again to continue live data.');
      return false;
    }
    if (rateLimited) {
      console.warn('[VOLUME SCANNER] ⚠️ Paused REST seed on IIFL 429 rate-limit signal; MQTT live stream continues updating.');
      return false;
    }
    nseVolumeSeededAt = Date.now();
    return true;
  } finally {
    nseVolumeSeedInFlight = false;
  }
}

function flushVolumeSubscribers() {
  for (const [, session] of browserSessions) {
    if (!session?.wsClients || session.wsClients.size === 0) continue;
    const subscribers = [];
    for (const ws of session.wsClients) {
      if (ws.readyState === 1 && ws.volumeView?.active && ws.bufferedAmount <= 512 * 1024) {
        subscribers.push(ws);
      }
    }
    if (subscribers.length === 0) continue;

    if (nseVolumeDirty) {
      sortNseVolumeUniverse(true);
    } else if (Date.now() - nseVolumeLastSortAt < 200) {
      // Nothing changed since last frame and no view needs re-sort
      continue;
    } else {
      continue;
    }

    // Cache serialized slice per (page, limit, query) so multiple open viewers share 1 stringify
    const pageCache = new Map();
    for (const ws of subscribers) {
      const p = ws.volumeView.page || 0;
      const lim = ws.volumeView.limit || 50;
      const q = ws.volumeView.q || '';
      const cacheKey = `${p}:${lim}:${q}`;
      let json = pageCache.get(cacheKey);
      if (!json) {
        json = JSON.stringify({
          type: 'volume_update',
          ...getVolumeScannerPage(session, p, lim, q),
        });
        pageCache.set(cacheKey, json);
      }
      try { ws.send(json); } catch (_) {}
    }
  }
}

function ensureVolumeBroadcastLoop() {
  if (volumeBroadcastTimer) return;
  volumeBroadcastTimer = setInterval(flushVolumeSubscribers, 250);
}

let scannerIdSet = new Set();
let scannerIdSourceVersion = '';

function rebuildScannerIdSet(session) {
  const next = new Set();
  const ma = session?.marketAnalysis;
  if (ma) {
    for (const list of [ma.highs, ma.lows, ma.gainers, ma.losers]) {
      if (!Array.isArray(list)) continue;
      for (const item of list) {
        if (!item) continue;
        if (item.instrumentId && /^\d+$/.test(String(item.instrumentId).trim())) {
          next.add(String(item.instrumentId).trim());
        } else if (item.symbol || item.nseSymbol) {
          const inst = findInstrumentBySymbol(item.nseSymbol || item.symbol, 'NSEEQ', false);
          if (inst?.instrumentId) {
            item.instrumentId = String(inst.instrumentId).trim();
            next.add(item.instrumentId);
          }
        }
      }
    }
  }
  scannerIdSet = next;
  scannerIdSourceVersion = `${next.size}:${Date.now()}`;
}

function isPriorityStreamTick(session, streamQuote) {
  const idStr = String(streamQuote?.instrumentId || '').trim();
  if (!idStr) return false;
  if (
    idStr === '999920000' || idStr === '26000' ||
    idStr === '999920005' || idStr === '26009' ||
    idStr === '999901' || idStr === '10001'
  ) {
    return true;
  }
  if (findQuoteIndex(session, streamQuote.exchange, idStr, '') >= 0) {
    return true;
  }
  if (scannerIdSet.has(idStr)) {
    return true;
  }
  return false;
}

// ---------------------------------------------------------------------------
// IIFL Real-Time Binary Market Data Stream Integration
// ---------------------------------------------------------------------------
function ensureIIFLStream(session) {
  if (!session || !session.accessToken) {
    if (iiflStream) {
      iiflStream.disconnect();
      iiflStream = null;
    }
    return;
  }

  if (iiflStream && iiflStream.isConnected && iiflStream.token === session.accessToken) {
    return;
  }

  if (!iiflStream) {
    iiflStream = new IIFLMarketDataStream();

    iiflStream.on('connected', () => {
      console.log('[IIFL STREAM] 🚀 Stream active! Registering batch subscriptions for Watchlist, Indices, and Market Analysis...');
      syncStreamSubscriptions(session);
    });

    iiflStream.on('quote', (streamQuote) => {
      // 1. Always update in-memory 3,580–4,000 NSE Volume Universe in O(1) (zero cloning)
      updateVolumeRecordFromQuote(streamQuote);

      // 2. Skip Action Watch / watchlist allocations for unwatched non-scanner NSE volume scrips
      if (!isPriorityStreamTick(session, streamQuote)) return;

      handleIncomingStreamQuote(session, streamQuote);
    });

    iiflStream.on('52w_high', (highEvent) => {
      handle52WEvent(session, highEvent.instrumentId, highEvent.week52High, true);
    });

    iiflStream.on('52w_low', (lowEvent) => {
      handle52WEvent(session, lowEvent.instrumentId, lowEvent.week52Low, false);
    });

    iiflStream.on('error', (err) => {
      console.warn('[IIFL STREAM] ⚠️ Stream error:', err.message);
    });
  }

  iiflStream.connect(session.accessToken);
}

function syncStreamSubscriptions(session) {
  if (!iiflStream || !iiflStream.isConnected || !session) return;
  
  const orderedTopics = [];
  const added = new Set();

  function addTopic(topic) {
    const clean = String(topic || '').trim().toLowerCase();
    if (clean && !added.has(clean)) {
      added.add(clean);
      orderedTopics.push(clean);
    }
  }

  // 1. Market Watch active watchlist scrips (e.g. 400 scrips) - full tick-by-tick quotes & depth
  if (Array.isArray(session.watchlist)) {
    session.watchlist.forEach((inst) => {
      if (inst.instrumentId && /^\d+$/.test(String(inst.instrumentId).trim())) {
        const ex = (inst.exchange || 'NSEEQ').toLowerCase();
        addTopic(`${ex}/${String(inst.instrumentId).trim()}`);
      }
    });
  }

  // 2. Major Indices
  addTopic('nseeq/999920000'); // Nifty 50
  addTopic('nseeq/999920005'); // Bank Nifty
  addTopic('bseeq/999901');    // Sensex

  // 3. Exchange-Wide Event Channels - IIFL broadcasts ALL 52W Highs/Lows across the NSE exchange
  addTopic('nseeq'); // prod/marketfeed/high52week/v1/nseeq & low52week/v1/nseeq
  addTopic('nsefo'); // prod/marketfeed/high52week/v1/nsefo & low52week/v1/nsefo

  // 4. Full NSE Active Equity Universe for real-time descending Volume Scanner
  // Strictly bounded under 6,000 max topics while preserving Market Watch reserve headroom
  if (nseVolumeRecords.length === 0 || nseVolumeUniverseVersion !== knownInstruments.size) {
    rebuildNseVolumeUniverse(session);
  }
  const volumeTopicBudget = Math.max(0, IIFL_MAX_CLIENT_TOPICS - IIFL_WATCHLIST_TOPIC_RESERVE);
  let volumeSubscribedCount = 0;
  for (let i = 0; i < nseVolumeRecords.length; i++) {
    if (orderedTopics.length >= volumeTopicBudget) break;
    const topic = `nseeq/${nseVolumeRecords[i].instrumentId}`;
    if (!added.has(topic)) {
      added.add(topic);
      orderedTopics.push(topic);
      volumeSubscribedCount++;
    } else {
      volumeSubscribedCount++;
    }
  }

  console.log(`[IIFL STREAM] 📡 Registering ${orderedTopics.length} ToS-compliant subscriptions (${session.watchlist?.length || 0} Watchlist + Indices + 52W + ${nseVolumeRecords.length} NSE Volume Universe)...`);
  iiflStream.subscribe(orderedTopics);
}

function handleIncomingStreamQuote(session, streamQuote) {
  if (!session || !streamQuote) return;

  // 0. Resolve scrip symbol and 52W bounds if missing from binary packet
  if (!streamQuote.symbol) {
    const inst = knownInstrument(streamQuote.exchange, streamQuote.instrumentId) || 
                 knownInstruments.get(`NSEEQ:${streamQuote.instrumentId}`) || 
                 knownInstruments.get(`BSEEQ:${streamQuote.instrumentId}`);
    if (inst && inst.symbol) {
      streamQuote.symbol = inst.symbol;
      streamQuote.displayName = inst.displayName || inst.symbol;
      streamQuote.segment = inst.segment || segmentLabel(streamQuote.exchange || 'NSEEQ');
    } else {
      const nseInfo = nseMaster.findInstrumentById?.(streamQuote.instrumentId);
      if (nseInfo && nseInfo.symbol) {
        streamQuote.symbol = `${nseInfo.symbol}-EQ`;
        streamQuote.displayName = nseInfo.companyName || streamQuote.symbol;
        streamQuote.segment = 'Equity';
      }
    }
  }

  if (streamQuote.symbol && (!streamQuote.week52High || !streamQuote.week52Low)) {
    const cleanSym = String(streamQuote.symbol).replace(/-(EQ|BE|SM|ST|BZ|E1|E2|N[1-9]|RR)$/i, '').toUpperCase().trim();
    const nse52 = nse52WMaster.get52WBounds(cleanSym) || nse52WMaster.get52WBounds(streamQuote.symbol);
    if (nse52) {
      if (!streamQuote.week52High && nse52.high > 0) streamQuote.week52High = nse52.high;
      if (!streamQuote.week52Low && nse52.low > 0) streamQuote.week52Low = nse52.low;
    }
  }

  // 1. Update Index data if this is an index instrument
  if (streamQuote.instrumentId === '999920000' || streamQuote.instrumentId === '26000') {
    if (!session.indicesData) session.indicesData = {};
    const idxData = {
      ltp: streamQuote.lastPrice,
      close: streamQuote.close,
      pct: streamQuote.pctChange,
      change: streamQuote.diff,
      updatedAt: Date.now()
    };
    session.indicesData['nifty'] = idxData;
    if (session.wsClients && session.wsClients.size > 0) {
      broadcastToSession(session, { type: 'delta_index', name: 'nifty', data: idxData });
    }
  } else if (streamQuote.instrumentId === '999920005' || streamQuote.instrumentId === '26009') {
    if (!session.indicesData) session.indicesData = {};
    const idxData = {
      ltp: streamQuote.lastPrice,
      close: streamQuote.close,
      pct: streamQuote.pctChange,
      change: streamQuote.diff,
      updatedAt: Date.now()
    };
    session.indicesData['banknifty'] = idxData;
    if (session.wsClients && session.wsClients.size > 0) {
      broadcastToSession(session, { type: 'delta_index', name: 'banknifty', data: idxData });
    }
  } else if (streamQuote.instrumentId === '999901' || streamQuote.instrumentId === '10001') {
    if (!session.indicesData) session.indicesData = {};
    const idxData = {
      ltp: streamQuote.lastPrice,
      close: streamQuote.close,
      pct: streamQuote.pctChange,
      change: streamQuote.diff,
      updatedAt: Date.now()
    };
    session.indicesData['sensex'] = idxData;
    if (session.wsClients && session.wsClients.size > 0) {
      broadcastToSession(session, { type: 'delta_index', name: 'sensex', data: idxData });
    }
  }

  // 2. Update session.quotes in-place in O(1) if in active watchlist
  let quoteUpdated = false;
  let currentQ = null;
  if (Array.isArray(session.quotes)) {
    const streamInstId = String(streamQuote.instrumentId || '').trim();
    const streamCleanSym = String(streamQuote.symbol || '').replace(/-(EQ|BE|SM|ST|BZ|E1|E2|N[1-9]|RR)$/i, '').toUpperCase().trim();

    const qIdx = findQuoteIndex(session, streamQuote.exchange, streamInstId, streamCleanSym);

    if (qIdx >= 0) {
      const existing = session.quotes[qIdx];
      let prev52High = existing.week52High || 0;
      let prev52Low = existing.week52Low || 0;

      if (prev52High === 0 || prev52Low === 0) {
        const cleanSym = String(existing.symbol || '').replace(/-(EQ|BE|SM|ST|BZ|E1|E2|N[1-9]|RR)$/i, '').toUpperCase().trim();
        const nse52 = nse52WMaster.get52WBounds(cleanSym) || nse52WMaster.get52WBounds(existing.symbol) || nseScraper.get52WBounds?.(cleanSym);
        if (nse52) {
          if (prev52High === 0 && nse52.high > 0) prev52High = nse52.high;
          if (prev52Low === 0 && nse52.low > 0) prev52Low = nse52.low;
        }
      }

      // Dynamic 52W bounds directly from IIFL and live ticks
      let new52High = streamQuote.week52High > 0 ? streamQuote.week52High : prev52High;
      let new52Low = streamQuote.week52Low > 0 ? streamQuote.week52Low : prev52Low;

      const liveHigh = Math.max(streamQuote.high || 0, streamQuote.lastPrice || 0, (!existing.isSimulation && existing.high) || 0);
      const liveLow = Math.min(
        streamQuote.low > 0 ? streamQuote.low : (streamQuote.lastPrice || 999999),
        (!existing.isSimulation && existing.low > 0) ? existing.low : (streamQuote.lastPrice || 999999)
      );

      if (new52High > 0 && liveHigh > new52High) new52High = liveHigh;
      if (new52Low > 0 && liveLow > 0 && liveLow < new52Low) new52Low = liveLow;

      currentQ = {
        ...existing,
        lastPrice: streamQuote.lastPrice,
        open: streamQuote.open || (!existing.isSimulation ? existing.open : streamQuote.lastPrice),
        // Use stream high/low with LTP fallback — NEVER fall back to simulation quote high/low
        // because simulation values are synthetic and would cause phantom breakout alerts
        high: streamQuote.high > 0 ? streamQuote.high : (existing.high > 0 && !existing.isSimulation ? existing.high : streamQuote.lastPrice),
        low: streamQuote.low > 0 ? streamQuote.low : (existing.low > 0 && !existing.isSimulation ? existing.low : streamQuote.lastPrice),
        close: streamQuote.close || (!existing.isSimulation ? existing.close : 0),
        pctChange: streamQuote.pctChange,
        diff: streamQuote.diff,
        bestBidPrice: streamQuote.bestBidPrice || existing.bestBidPrice,
        bestBidQty: streamQuote.bestBidQty || existing.bestBidQty,
        bestAskPrice: streamQuote.bestAskPrice || existing.bestAskPrice,
        bestAskQty: streamQuote.bestAskQty || existing.bestAskQty,
        tradedVolume: streamQuote.tradedVolume || existing.tradedVolume,
        week52High: new52High,
        week52Low: new52Low,
        isReal52W: Boolean(new52High > 0),
        updatedAt: streamQuote.updatedAt,
        exchangeTime: streamQuote.exchangeTime || null,
        lastMqttTickAt: Date.now(),
        isSimulation: false
      };
      session.quotes[qIdx] = currentQ;
      quoteUpdated = true;
    }
  }

  // 3. Update scanner lists in-place ONLY if scanner data exists
  const cleanSym = String(streamQuote.symbol || '').replace(/-(EQ|BE|SM|ST|BZ|E1|E2)$/i, '').toUpperCase().trim();
  if (session.marketAnalysis) {
    updateScannerItemInPlace(session.marketAnalysis.highs, streamQuote, cleanSym);
    updateScannerItemInPlace(session.marketAnalysis.lows, streamQuote, cleanSym);
    updateScannerItemInPlace(session.marketAnalysis.gainers, streamQuote, cleanSym);
    updateScannerItemInPlace(session.marketAnalysis.losers, streamQuote, cleanSym);
  }

  // 4. Update scanner quotes cache
  if (!session.scannerQuotesCache) session.scannerQuotesCache = new Map();
  session.scannerQuotesCache.set(String(streamQuote.instrumentId), streamQuote);

  // 5. Trigger real-time Action Watch breakout detection strictly for Market Watch scrips
  let newEvents = [];
  if (quoteUpdated && currentQ && currentQ.lastPrice > 0) {
    newEvents = updateActionWatch(session, [currentQ]);
  }

  // 6. Real-time push: Breakout alerts fire in 0ms with priority:true! Routine quote ticks coalesce every 50ms
  //    so browser WebSocket never builds a FIFO queue or freezes DOM.
  if (quoteUpdated && session.wsClients && session.wsClients.size > 0) {
    const deltaPayload = {
      type: 'delta',
      id: String(streamQuote.instrumentId),
      ex: streamQuote.exchange,
      lp: currentQ.lastPrice,
      pct: currentQ.pctChange,
      diff: currentQ.diff,
      h: currentQ.high,
      l: currentQ.low,
      o: currentQ.open,
      c: currentQ.close,
      bp: currentQ.bestBidPrice,
      bq: currentQ.bestBidQty,
      ap: currentQ.bestAskPrice,
      aq: currentQ.bestAskQty,
      v: currentQ.tradedVolume,
      w52h: currentQ.week52High || 0,
      w52l: currentQ.week52Low || 0,
      time: streamQuote.updatedAt,
      serverEmitMs: Date.now(),
    };

    if (newEvents.length > 0) {
      deltaPayload.newEvents = newEvents;
      broadcastToSession(session, deltaPayload, { priority: true });
    } else {
      queueDeltaBroadcast(session, deltaPayload);
    }
  }
}

const pendingQuoteDeltas = new Map();
let deltaFlushTimer = null;
let analysisBroadcastTimer = null;

function queueDeltaBroadcast(session, deltaPayload) {
  if (!session?.wsClients || session.wsClients.size === 0 || !deltaPayload) return;
  const k = `${deltaPayload.ex || 'NSEEQ'}:${deltaPayload.id}`;
  pendingQuoteDeltas.set(k, deltaPayload);
  if (deltaFlushTimer) return;
  deltaFlushTimer = setTimeout(() => {
    deltaFlushTimer = null;
    if (!session.wsClients || session.wsClients.size === 0 || pendingQuoteDeltas.size === 0) {
      pendingQuoteDeltas.clear();
      return;
    }
    const items = Array.from(pendingQuoteDeltas.values());
    pendingQuoteDeltas.clear();
    broadcastToSession(session, {
      type: 'delta_batch',
      items,
      serverEmitMs: Date.now(),
    }, { priority: false });
  }, 50); // Coalesce normal quote ticks to 20 FPS max without delaying breakouts
}

function scheduleAnalysisBroadcast(session) {
  if (!session?.wsClients || session.wsClients.size === 0) return;
  if (analysisBroadcastTimer) return;
  analysisBroadcastTimer = setTimeout(() => {
    analysisBroadcastTimer = null;
    if (!session.wsClients || session.wsClients.size === 0) return;
    broadcastToSession(session, {
      type: 'analysis_update',
      marketAnalysis: session.marketAnalysis,
      timestamp: new Date().toISOString(),
    }, { priority: false });
  }, 1000);
}

function updateScannerItemInPlace(list, streamQuote, cleanSym) {
  if (!Array.isArray(list)) return;
  const item = list.find(it => {
    const s = String(it.nseSymbol || it.symbol || '').replace(/-(EQ|BE|SM|ST|BZ|E1|E2)$/i, '').toUpperCase().trim();
    return s === cleanSym || String(it.instrumentId) === String(streamQuote.instrumentId);
  });
  if (item) {
    item.lastPrice = streamQuote.lastPrice;
    if (streamQuote.high > 0) item.high = streamQuote.high;
    if (streamQuote.low > 0) item.low = streamQuote.low;
    if (streamQuote.open > 0) item.open = streamQuote.open;
    if (streamQuote.close > 0) item.prevClose = streamQuote.close;
    item.pctChange = streamQuote.pctChange;
    item.diff = streamQuote.diff;
    if (streamQuote.tradedVolume > 0) item.tradedVolume = streamQuote.tradedVolume;
    if (streamQuote.week52High > 0) item.week52High = streamQuote.week52High;
    if (streamQuote.week52Low > 0) item.week52Low = streamQuote.week52Low;
    item.updatedAt = streamQuote.updatedAt;
  }
}

/**
 * Direct event receiver for on_high_52_week_data_received & on_low_52_week_data_received
 * Fires ONLY when official IIFL exchange 52W event occurs (0 backend CPU stress per ordinary tick).
 */
function handle52WEvent(session, instrumentId, price, isHigh) {
  if (!session || !instrumentId || !price) return;
  const instIdStr = String(instrumentId).trim();

  // 1. Resolve Instrument details - STRICTLY NSE ONLY
  const inst = knownInstrument('NSEEQ', instIdStr) ||
               knownInstruments.get(`NSEEQ:${instIdStr}`) ||
               session.quotes?.find(q => String(q.instrumentId) === instIdStr && String(q.exchange || 'NSEEQ').toUpperCase().startsWith('NSE'));

  let sym = inst?.symbol;
  let companyName = inst?.displayName || inst?.symbol;
  let exchange = 'NSEEQ';

  if (!sym) {
    const nseInfo = nseMaster.findInstrumentById?.(instIdStr);
    if (nseInfo && nseInfo.symbol) {
      sym = `${nseInfo.symbol}-EQ`;
      companyName = nseInfo.companyName || sym;
    }
  }

  // Reject any unmapped BSE token or non-NSE instrument
  if (!sym || sym.startsWith('TOKEN-') || /^\d+$/.test(sym)) {
    return;
  }

  const cleanSym = String(sym || '').replace(/-(EQ|BE|SM|ST|BZ|E1|E2|N[1-9]|RR)$/i, '').toUpperCase().trim();
  const nse52 = cleanSym ? (nse52WMaster.get52WBounds(cleanSym) || nse52WMaster.get52WBounds(sym)) : null;

  // 2. Fetch latest live price data from quote cache or live quotes or NSE volume store
  const liveQuote = session.quotes?.find(q => String(q.instrumentId) === instIdStr) ||
                    nseVolumeById.get(instIdStr) ||
                    session.scannerQuotesCache?.get(instIdStr);

  const ltp = liveQuote?.lastPrice || price;
  const highVal = Math.max(price, liveQuote?.high || price);
  const lowVal = liveQuote?.low || price;
  const openVal = liveQuote?.open || ltp;
  const prevClose = liveQuote?.close || liveQuote?.prevClose || (liveQuote?.pctChange ? +(ltp / (1 + liveQuote.pctChange / 100)).toFixed(2) : ltp);
  const pctChange = liveQuote?.pctChange ?? (prevClose > 0 ? +(((ltp - prevClose) / prevClose) * 100).toFixed(2) : 0);
  const diff = prevClose > 0 ? +(ltp - prevClose).toFixed(2) : 0;
  const volume = liveQuote?.tradedVolume || liveQuote?.volume || 0;

  const w52High = isHigh ? price : (liveQuote?.week52High || nse52?.high || 0);
  const w52Low = !isHigh ? price : (liveQuote?.week52Low || nse52?.low || 0);

  // 3. Update session.quotes if present
  if (Array.isArray(session.quotes)) {
    const q = session.quotes.find(item => String(item.instrumentId) === instIdStr && String(item.exchange || 'NSEEQ').toUpperCase().startsWith('NSE')) ||
              session.quotes.find(item => String(item.instrumentId) === instIdStr);
    if (q) {
      if (isHigh) {
        q.week52High = price;
        q.isReal52W = true;
      } else {
        q.week52Low = price;
        q.isReal52W = true;
      }
    }
  }

  // 4. Update Action Watch events in session
  if (Array.isArray(session.actionWatch)) {
    session.actionWatch.forEach(ev => {
      if (String(ev.instrumentId) === instIdStr) {
        if (isHigh) ev.week52High = price;
        else ev.week52Low = price;
      }
    });
  }

  // 5. Append / Prepend to 52W High or 52W Low list in Market Analysis
  if (session.marketAnalysis) {
    const targetList = isHigh ? session.marketAnalysis.highs : session.marketAnalysis.lows;
    if (Array.isArray(targetList)) {
      const existingIdx = targetList.findIndex(it => {
        const s = String(it.nseSymbol || it.symbol || '').replace(/-(EQ|BE|SM|ST|BZ|E1|E2)$/i, '').toUpperCase().trim();
        return (cleanSym && s === cleanSym) || String(it.instrumentId) === instIdStr;
      });

      if (existingIdx >= 0) {
        const item = targetList[existingIdx];
        item.lastPrice = ltp;
        item.pctChange = pctChange;
        item.diff = diff;
        if (isHigh) item.week52High = price;
        else item.week52Low = price;
        if (highVal > 0) item.high = highVal;
        if (lowVal > 0) item.low = lowVal;
        if (volume > 0) item.tradedVolume = volume;
        item.updatedAt = new Date().toISOString();
        item.isRealtime52W = true;
        item.hitTime = indiaTimeString();
        if (existingIdx > 0) {
          targetList.splice(existingIdx, 1);
          targetList.unshift(item);
        }
      } else {
        const newItem = {
          symbol: sym ? `${cleanSym}-EQ` : `TOKEN-${instIdStr}`,
          nseSymbol: cleanSym || sym || instIdStr,
          companyName: companyName || cleanSym || `Token ${instIdStr}`,
          lastPrice: ltp,
          pctChange,
          diff,
          prevClose,
          high: highVal,
          low: lowVal,
          open: openVal,
          tradedVolume: volume,
          week52High: w52High,
          week52Low: w52Low,
          instrumentId: instIdStr,
          exchange,
          updatedAt: new Date().toISOString(),
          isRealtime52W: true,
          hitTime: indiaTimeString()
        };
        targetList.unshift(newItem);
        if (targetList.length > 500) targetList.pop();
      }
      scannerIdSet.add(instIdStr);
    }
  }

  // 6. Instantly broadcast live 52W event tick to connected browser WebSocket clients + schedule analysis tab sync
  if (session.wsClients && session.wsClients.size > 0) {
    broadcastToSession(session, {
      type: 'delta',
      id: instIdStr,
      ex: exchange,
      lp: ltp,
      pct: pctChange,
      diff,
      w52h: isHigh ? price : w52High,
      w52l: !isHigh ? price : w52Low,
      is52WEvent: true,
      time: new Date().toISOString(),
      serverEmitMs: Date.now()
    }, { priority: true });
    scheduleAnalysisBroadcast(session);
  }
}

// ---------------------------------------------------------------------------
// IIFL API integration
// ---------------------------------------------------------------------------
function clearSession(session, message) {
  session.accessToken = null;
  session.expiresAt = null;
  session.authenticatedAt = null;
  session.mode = 'SIMULATION';
  session.lastError = message || null;
  session.actionWatch = [];
  session.intradayRanges.clear();
  pendingQuoteDeltas.clear();
  session.quotes = session.watchlist.map((inst, idx) => makeSimulationQuote(inst, idx));
  rebuildQuoteIndex(session);
  rebuildNseVolumeUniverse(session);
  ensureIIFLStream(session);
  saveGlobalState();
  if (session.wsClients?.size > 0) {
    broadcastToSession(session, {
      type: 'watchlist',
      quotes: session.quotes,
      watchlist: publicWatchlist(session),
      actionWatch: session.actionWatch,
      session: publicSession(session),
      serverTimeMs: Date.now(),
    }, { priority: true });
  }
}

function extractToken(payload) {
  return payload?.access_token || payload?.accessToken || payload?.result?.access_token || payload?.result?.accessToken || payload?.result?.userSession || payload?.userSession || payload?.token || null;
}

function callbackClientId(req) {
  const value = req.query.clientId || req.query.clientid || req.query.clientCode || req.query.clientcode || req.query.client_id;
  return typeof value === 'string' && value.trim() ? value.trim() : null;
}

async function exchangeAuthorizationCode(code, clientId, session) {
  if (!clientId) throw new Error('The IIFL callback did not include a client ID. Confirm the current /getusersession request schema with IIFL before enabling live login.');
  const checksum = crypto.createHash('sha256').update(`${clientId}${code}${CONFIG.appSecret}`).digest('hex');
  const response = await axios.post(`${CONFIG.apiBaseUrl}/getusersession`, { clientId, checkSum: checksum }, {
    headers: { 
      'Content-Type': 'application/json',
      'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/122.0.0.0 Safari/537.36',
      'AppKey': CONFIG.appKey 
    }, 
    timeout: 15000,
  });
  const token = extractToken(response.data);
  if (!token) throw new Error('IIFL did not return an access token. Verify the app key, client ID, redirect URI, and token endpoint settings.');
  session.accessToken = token;
  session.authenticatedAt = new Date().toISOString();
  const expiresIn = number(response.data?.expires_in ?? response.data?.result?.expires_in, 0);
  session.expiresAt = expiresIn ? new Date(Date.now() + expiresIn * 1000).toISOString() : null;
  session.mode = 'LIVE';
  session.lastError = null;

  // Fresh live session on login: clear old notifications, prior ranges, and simulation quotes
  // Initial live quote ticks anchor the day's baseline, and notifications only fire when new ticks make a new Day High/Low!
  session.actionWatch = [];
  session.actionWatchDate = indiaTradingDate();
  session.intradayRanges.clear();
  pendingQuoteDeltas.clear();
  session.quotes = session.watchlist.map((inst, idx) => makeEmptyLiveQuote(inst, idx));
  rebuildQuoteIndex(session);
  resetNseVolumeUniverseForLive();
  saveGlobalState();

  // Launch real-time binary stream
  ensureIIFLStream(session);

  // Backfill full ~3,580-4,000 NSE Equity Day Volumes once in gentle ToS-paced background chunks (~4.7 RPS)
  setTimeout(() => {
    if (session.mode === 'LIVE' && session.accessToken) {
      seedNseVolumeViaRest(session).catch(() => {});
    }
  }, 4000);
}

let rateLimitBackoffMs = 0;
let scannerCursor = 0;
const inFlightQuotesMap = new Map();
const suffixStripRegex = /-(EQ|BE|SM|ST|BZ|E1|E2|N[1-9]|RR)$/i;

function mapRestResultsByKey(results) {
  const resultsByKey = new Map();
  for (const quote of results) {
    if (!quote) continue;
    const rawEx = String(quote.exchange ?? quote.ExchangeSegment ?? '').toUpperCase().trim();
    const candidates = [
      quote.instrumentId,
      quote.InstrumentId,
      quote.InstrumentID,
      quote.token,
      quote.Token,
      quote.ScripCode,
      quote.scripCode,
      quote.Scripcode,
      quote.ExchangeInstrumentID,
      quote.exchangeInstrumentID,
      quote.ExchangeInstrumentId,
      quote.exchangeInstrumentId,
    ];
    for (const c of candidates) {
      if (c !== undefined && c !== null && String(c).trim() !== '') {
        const idStr = String(c).trim();
        if (rawEx) resultsByKey.set(`${rawEx}:${idStr}`, quote);
        if (!resultsByKey.has(idStr)) resultsByKey.set(idStr, quote);
      }
    }
    const sym = quote.symbol ?? quote.Symbol ?? quote.TradingSymbol ?? quote.tradingSymbol ?? quote.DisplayName;
    if (sym) {
      const upperSym = String(sym).trim().toUpperCase();
      resultsByKey.set(upperSym, quote);
      resultsByKey.set(upperSym.replace(suffixStripRegex, '').trim(), quote);
    }
  }
  return resultsByKey;
}

function lookupRestQuote(resultsByKey, instrument) {
  if (!resultsByKey || !instrument) return null;
  const ex = exchangeCode(instrument.exchange, instrument.segment);
  const idStr = String(instrument.instrumentId || '').trim();
  return resultsByKey.get(`${ex}:${idStr}`) || resultsByKey.get(idStr) || null;
}

function quoteToDelta(quote, newEvents = []) {
  const payload = {
    type: 'delta',
    id: String(quote.instrumentId),
    ex: quote.exchange || 'NSEEQ',
    lp: quote.lastPrice,
    pct: quote.pctChange,
    diff: quote.diff,
    h: quote.high,
    l: quote.low,
    o: quote.open,
    c: quote.close,
    bp: quote.bestBidPrice,
    bq: quote.bestBidQty,
    ap: quote.bestAskPrice,
    aq: quote.bestAskQty,
    v: quote.tradedVolume,
    w52h: quote.week52High || 0,
    w52l: quote.week52Low || 0,
    time: quote.updatedAt || new Date().toISOString(),
    serverEmitMs: Date.now(),
  };
  if (Array.isArray(newEvents) && newEvents.length > 0) {
    payload.newEvents = newEvents;
  }
  return payload;
}

async function postMarketQuotesChunks(accessToken, chunks, timeoutMs = 4000, options = {}) {
  const results = [];
  let authFailed = false;
  let rateLimited = false;
  let lastErrorMsg = '';

  const {
    concurrency = 5,
    pauseMs = 250,
    stopOnRateLimit = false,
    shouldAbort = null,
    onBatchResults = null,
  } = options;

  const headers = {
    ...IIFL_HEADERS,
    'Content-Type': 'application/json',
    'Authorization': `Bearer ${accessToken}`,
  };

  // Pace concurrent requests so bursts stay comfortably below IIFL 10 RPS rate limit
  const BATCH_CONCURRENCY = Math.max(1, Number(concurrency) || 5);
  for (let i = 0; i < chunks.length; i += BATCH_CONCURRENCY) {
    if (typeof shouldAbort === 'function' && shouldAbort()) break;
    const batch = chunks.slice(i, i + BATCH_CONCURRENCY);
    const settled = await Promise.allSettled(
      batch.map(chunk => axios.post(`${CONFIG.apiBaseUrl}/marketdata/marketquotes`, chunk, { headers, timeout: timeoutMs }))
    );

    const batchResults = [];
    for (const outcome of settled) {
      if (outcome.status === 'fulfilled') {
        const res = outcome.value;
        if (res && Array.isArray(res.data?.result)) {
          batchResults.push(...res.data.result);
        }
      } else {
        const err = outcome.reason;
        if (err.response?.status === 401 || err.response?.status === 403) {
          authFailed = true;
          lastErrorMsg = err.response?.data?.message || 'IIFL session expired';
        } else if (err.response?.status === 429 || err.response?.data?.message?.toLowerCase().includes('rate limit')) {
          rateLimited = true;
        } else {
          lastErrorMsg = err.response?.data?.message || err.message;
        }
      }
    }

    if (batchResults.length > 0) {
      if (typeof onBatchResults === 'function') {
        onBatchResults(batchResults);
      } else {
        results.push(...batchResults);
      }
    }

    if (authFailed || (stopOnRateLimit && rateLimited)) break;
    if (i + BATCH_CONCURRENCY < chunks.length) {
      await new Promise(resolve => setTimeout(resolve, pauseMs));
    }
  }

  return { results, authFailed, rateLimited, lastErrorMsg };
}

async function refreshStaleWatchlistViaRest(session) {
  if (!session || !session.accessToken || session.mode !== 'LIVE') return [];
  if (!isMarketOpen()) return [];
  if (session.inFlightSafetySweep) return [];

  const now = Date.now();
  const STALE_THRESHOLD_MS = 3000;
  const staleInstruments = [];

  for (let i = 0; i < (session.watchlist || []).length; i++) {
    const inst = session.watchlist[i];
    const idStr = String(inst?.instrumentId || '').trim();
    if (!/^\d+$/.test(idStr)) continue;
    const q = session.quotes?.[i];
    const mqttAgeMs = q?.lastMqttTickAt ? (now - q.lastMqttTickAt) : Infinity;
    if (mqttAgeMs >= STALE_THRESHOLD_MS) {
      staleInstruments.push({ inst, idx: i });
    }
  }

  if (staleInstruments.length === 0) return [];

  // Rotate slice of up to 50 quiet scrips per sweep tick (~0.5-0.66 RPS -> < 7% of IIFL 10 RPS limit)
  const SLICE_SIZE = 50;
  const cursor = (session.safetySweepCursor || 0) % staleInstruments.length;
  const slice = [];
  for (let i = 0; i < Math.min(SLICE_SIZE, staleInstruments.length); i++) {
    slice.push(staleInstruments[(cursor + i) % staleInstruments.length]);
  }
  session.safetySweepCursor = (cursor + slice.length) % staleInstruments.length;

  session.inFlightSafetySweep = true;
  const reqStartedAt = Date.now();
  try {
    const chunk = slice.map(({ inst }) => ({
      exchange: inst.exchange || 'NSEEQ',
      instrumentId: String(inst.instrumentId).trim(),
    }));
    const { results, authFailed, rateLimited } = await postMarketQuotesChunks(session.accessToken, [chunk], 3500);

    if (authFailed) {
      clearSession(session, 'IIFL session expired. Sign in again to continue live data.');
      return [];
    }
    if (rateLimited) {
      rateLimitBackoffMs = Math.min((rateLimitBackoffMs || 500) * 2, 5000);
      return [];
    }
    if (results.length === 0) return [];

    const resultsByKey = mapRestResultsByKey(results);
    const touchedQuotes = [];

    for (const { inst, idx } of slice) {
      const raw = lookupRestQuote(resultsByKey, inst);
      if (!raw) continue;

      const existing = session.quotes?.[idx];
      // Do not overwrite if MQTT delivered a fresher live tick while this HTTP call was in flight
      if (existing && !existing.isSimulation && existing.lastMqttTickAt && existing.lastMqttTickAt >= reqStartedAt) {
        continue;
      }

      const fallback = (existing && !existing.isSimulation) ? existing : makeEmptyLiveQuote(inst, idx);
      const parsed = quoteFromPayload(raw, fallback, idx);
      if (!parsed.lastPrice || parsed.lastPrice <= 0) continue;

      const mergedHigh = existing && !existing.isSimulation && existing.high > 0
        ? Math.max(existing.high, parsed.high || 0, parsed.lastPrice)
        : (parsed.high || parsed.lastPrice);
      const mergedLowCandidates = [
        existing && !existing.isSimulation && existing.low > 0 ? existing.low : 0,
        parsed.low > 0 ? parsed.low : 0,
        parsed.lastPrice,
      ].filter(v => v > 0);
      const mergedLow = mergedLowCandidates.length > 0 ? Math.min(...mergedLowCandidates) : parsed.lastPrice;

      const nextQ = {
        ...fallback,
        ...parsed,
        high: mergedHigh,
        low: mergedLow,
        lastMqttTickAt: existing?.lastMqttTickAt || 0,
        lastRestTickAt: Date.now(),
        isSimulation: false,
      };
      if (Array.isArray(session.quotes) && session.quotes[idx]) {
        session.quotes[idx] = nextQ;
      }
      touchedQuotes.push(nextQ);
    }

    if (touchedQuotes.length === 0) return [];

    const events = updateActionWatch(session, touchedQuotes);
    const eventsByKey = new Map();
    for (const ev of events) {
      const ek = instrumentKey(ev);
      if (!eventsByKey.has(ek)) eventsByKey.set(ek, []);
      eventsByKey.get(ek).push(ev);
      console.warn(`[ACTION WATCH] 🛡️ Safety-net caught quiet scrip breakout: ${ev.symbol} ${ev.status} @ ₹${ev.lastPrice}`);
    }

    for (const q of touchedQuotes) {
      const qEvents = eventsByKey.get(instrumentKey(q)) || [];
      if (qEvents.length > 0) {
        broadcastToSession(session, quoteToDelta(q, qEvents), { priority: true });
      } else {
        queueDeltaBroadcast(session, quoteToDelta(q));
      }
    }

    return events;
  } catch (_) {
    return [];
  } finally {
    session.inFlightSafetySweep = false;
  }
}

async function fetchSingleWatchlistQuote(session, instrument) {
  if (!session || !session.accessToken || session.mode !== 'LIVE' || !instrument) return;
  try {
    const chunk = [{
      exchange: instrument.exchange || 'NSEEQ',
      instrumentId: String(instrument.instrumentId).trim(),
    }];
    const { results, authFailed } = await postMarketQuotesChunks(session.accessToken, [chunk], 4000);
    if (authFailed) {
      clearSession(session, 'IIFL session expired. Sign in again to continue live data.');
      return;
    }
    if (!results || results.length === 0) return;

    const resultsByKey = mapRestResultsByKey(results);
    const raw = lookupRestQuote(resultsByKey, instrument);
    if (!raw) return;

    const idx = findQuoteIndex(session, instrument.exchange, instrument.instrumentId);
    if (idx < 0) return;

    const existing = session.quotes[idx];
    const fallback = (existing && !existing.isSimulation) ? existing : makeEmptyLiveQuote(instrument, idx);
    const nextQ = {
      ...fallback,
      ...quoteFromPayload(raw, fallback, idx),
      lastMqttTickAt: existing?.lastMqttTickAt || 0,
      lastRestTickAt: Date.now(),
      isSimulation: false,
    };
    session.quotes[idx] = nextQ;
    const events = nextQ.lastPrice > 0 ? updateActionWatch(session, [nextQ]) : [];
    if (session.wsClients?.size > 0) {
      broadcastToSession(session, quoteToDelta(nextQ, events), { priority: true });
    }
  } catch (_) {}
}

async function refreshLiveQuotes(session, options = {}) {
  if (!session.accessToken) return { success: false, events: [] };
  const { forceRest = false, watchlistOnly = false } = options;

  // Primary path when IIFL Binary MQTT Stream is active: REST poll is bypassed here;
  // quiet scrips are handled smoothly by refreshStaleWatchlistViaRest at ~0.5 RPS.
  if (!forceRest && iiflStream && iiflStream.isConnected) {
    return { success: true, events: [], mode: 'stream' };
  }

  const sessionId = session.id || 'default';
  const now = Date.now();
  const lastTime = inFlightQuotesMap.get(sessionId) || 0;
  if (!forceRest && now - lastTime < 500) {
    return { success: true, events: [] };
  }
  inFlightQuotesMap.set(sessionId, now);

  // Build consolidated request payload: Watchlist + Indices (+ optional scanner lists)
  const requestInstruments = new Map();
  session.watchlist.forEach((inst) => requestInstruments.set(instrumentKey(inst), { exchange: inst.exchange, instrumentId: inst.instrumentId, symbol: inst.symbol, isWatchlist: true }));

  const suffixRegex = /-(EQ|BE|SM|ST|BZ|E1|E2|N[1-9]|RR)$/i;
  let mergedHighsList = [];
  let mergedLowsList = [];
  let cleanGainersList = [];
  let cleanLosersList = [];
  const realNseData = nseScraper.getNSEMarketWideData();

  if (!watchlistOnly) {
    const highsMcList = realNseData.highs_mc || [];
    const highsNseList = realNseData.highs || [];
    const lowsMcList = realNseData.lows_mc || [];
    const lowsNseList = realNseData.lows || [];
    const rawGainersList = realNseData.gainers || [];
    const rawLosersList = realNseData.losers || [];

    const mergedHighsMap = new Map();
    highsMcList.forEach((item) => {
      const symKey = String(item.nseSymbol || item.symbol || '').replace(suffixRegex, '').toUpperCase().trim();
      if (symKey && !mergedHighsMap.has(symKey)) mergedHighsMap.set(symKey, { ...item, symbol: item.symbol || `${symKey}-EQ` });
    });
    highsNseList.forEach((item) => {
      const symKey = String(item.nseSymbol || item.symbol || '').replace(suffixRegex, '').toUpperCase().trim();
      if (symKey && !mergedHighsMap.has(symKey)) mergedHighsMap.set(symKey, { ...item, symbol: item.symbol || `${symKey}-EQ` });
    });
    mergedHighsList = Array.from(mergedHighsMap.values());

    const mergedLowsMap = new Map();
    lowsMcList.forEach((item) => {
      const symKey = String(item.nseSymbol || item.symbol || '').replace(suffixRegex, '').toUpperCase().trim();
      if (symKey && !mergedLowsMap.has(symKey)) mergedLowsMap.set(symKey, { ...item, symbol: item.symbol || `${symKey}-EQ` });
    });
    lowsNseList.forEach((item) => {
      const symKey = String(item.nseSymbol || item.symbol || '').replace(suffixRegex, '').toUpperCase().trim();
      if (symKey && !mergedLowsMap.has(symKey)) mergedLowsMap.set(symKey, { ...item, symbol: item.symbol || `${symKey}-EQ` });
    });
    mergedLowsList = Array.from(mergedLowsMap.values());

    cleanGainersList = rawGainersList.map(item => {
      const nseSym = item.nseSymbol || nseMaster.resolveNSESymbol(item.companyName || item.symbol) || String(item.symbol || '').replace(suffixRegex, '');
      return { ...item, nseSymbol: nseSym, symbol: item.symbol || `${nseSym}-EQ` };
    });

    cleanLosersList = rawLosersList.map(item => {
      const nseSym = item.nseSymbol || nseMaster.resolveNSESymbol(item.companyName || item.symbol) || String(item.symbol || '').replace(suffixRegex, '');
      return { ...item, nseSymbol: nseSym, symbol: item.symbol || `${nseSym}-EQ` };
    });
  }

  // Major Index Tokens
  const iiflIndexInstruments = [
    { exchange: 'NSEEQ', instrumentId: '999920000', name: 'nifty', altIds: ['26000', 'NIFTY 50', 'NIFTY'] },
    { exchange: 'NSEEQ', instrumentId: '999920005', name: 'banknifty', altIds: ['26009', 'NIFTY BANK', 'BANKNIFTY'] },
    {
      exchange: TERMINAL_INDEX_MAP['sensex']?.iiflPayload?.exchange || 'BSEEQ',
      instrumentId: String(TERMINAL_INDEX_MAP['sensex']?.iiflPayload?.exchangeInstrumentID || '999901'),
      name: 'sensex',
      altIds: ['999901', '10001', 'SENSEX', 'BSE SENSEX']
    }
  ];

  iiflIndexInstruments.forEach((inst) => {
    requestInstruments.set(instrumentKey(inst), { exchange: inst.exchange, instrumentId: inst.instrumentId, symbol: inst.name, isWatchlist: false });
  });

  if (!watchlistOnly) {
    const allScannerItems = [...mergedHighsList, ...mergedLowsList, ...cleanGainersList, ...cleanLosersList];
    if (allScannerItems.length > 0) {
      // Always rotate a slice of 50 scanner items so REST polling stays well within 10 RPS
      const SCANNER_SLICE_SIZE = 50;
      const slice = allScannerItems.slice(scannerCursor, scannerCursor + SCANNER_SLICE_SIZE);
      scannerCursor = (scannerCursor + SCANNER_SLICE_SIZE) >= allScannerItems.length ? 0 : scannerCursor + SCANNER_SLICE_SIZE;

      slice.forEach((item) => {
        const inst = findInstrumentBySymbol(item.nseSymbol || item.symbol) || (item.instrumentId && /^\d+$/.test(String(item.instrumentId)) ? item : null);
        if (inst && inst.instrumentId && /^\d+$/.test(String(inst.instrumentId).trim())) {
          const k = instrumentKey(inst);
          if (!requestInstruments.has(k)) {
            requestInstruments.set(k, { exchange: inst.exchange || 'NSEEQ', instrumentId: String(inst.instrumentId).trim(), symbol: inst.symbol, isWatchlist: false });
          }
        }
      });
    }
  }

  const payload = Array.from(requestInstruments.values())
    .filter(({ instrumentId }) => /^\d+$/.test(String(instrumentId).trim()))
    .map(({ exchange, instrumentId }) => ({ exchange: exchange || 'NSEEQ', instrumentId: String(instrumentId).trim() }));

  if (payload.length === 0) {
    inFlightQuotesMap.delete(sessionId);
    return { success: false, events: [] };
  }

  // IIFL API limit: Max 50 instruments per marketquotes request.
  const CHUNK_SIZE = 50;
  const chunks = [];
  for (let i = 0; i < payload.length; i += CHUNK_SIZE) {
    chunks.push(payload.slice(i, i + CHUNK_SIZE));
  }

  try {
    const { results, authFailed, rateLimited, lastErrorMsg } = await postMarketQuotesChunks(session.accessToken, chunks, 4000);

    if (authFailed) {
      console.warn('[IIFL AUTH EXPIRED] ⚠️ Token is no longer valid. Switching session to SIMULATION mode.');
      clearSession(session, 'IIFL session expired. Sign in again to continue live data.');
      advanceSimulation(session);
      return { success: false, events: [], touchedQuotes: [] };
    }

    if (rateLimited) {
      rateLimitBackoffMs = Math.min((rateLimitBackoffMs || 500) * 2, 5000);
      console.warn(`[IIFL RATE LIMIT] ⚠️ HTTP 429 Rate limit reached on chunk. Backing off ${rateLimitBackoffMs}ms to protect server IP.`);
      session.lastError = `IIFL Rate limit active (${rateLimitBackoffMs}ms backoff)`;
    }

    if (results.length === 0 && lastErrorMsg && !rateLimited) {
      session.lastError = 'IIFL market data request failed: ' + lastErrorMsg;
    }

    const previous = new Map(session.quotes.map((quote) => [instrumentKey(quote), quote]));
    const resultsByKey = mapRestResultsByKey(results);

    // Persistent scanner quotes cache so all scanner tables stay enriched between rotation ticks
    if (!session.scannerQuotesCache) session.scannerQuotesCache = new Map();
    for (const [id, quote] of resultsByKey) {
      session.scannerQuotesCache.set(id, quote);
    }

    // Update live index data inside session from single batch response
    if (!session.indicesData) session.indicesData = {};
    for (const inst of iiflIndexInstruments) {
      let raw = resultsByKey.get(inst.instrumentId);
      if (!raw && inst.altIds) {
        for (const alt of inst.altIds) {
          raw = resultsByKey.get(alt);
          if (raw) break;
        }
      }
      if (raw) {
        const ltp = extract(raw, ['ltp', 'lastPrice', 'lastTradedPrice', 'LastTradedPrice', 'LTP', 'LastPrice'], 0, false);
        let close = extract(raw, ['PClose', 'pClose', 'close', 'previousClose', 'pcClose', 'Close', 'PreviousClose', 'ClosePrice', 'PrevClose'], 0, false);

        const pctKeys = ['pctChange', 'changePercent', 'PercentChange', 'ChangePercent', 'ChangePercentage', 'PcntChg', 'NetChangePercentage'];
        const chgKeys = ['change', 'Change', 'NetChange', 'PriceChange', 'NetChangePrice'];
        let rawPct = null, rawChg = null;
        for (const k of pctKeys) {
          if (raw[k] !== undefined && raw[k] !== null && raw[k] !== '') {
            const n = Number(raw[k]);
            if (!isNaN(n)) { rawPct = n; break; }
          }
        }
        for (const k of chgKeys) {
          if (raw[k] !== undefined && raw[k] !== null && raw[k] !== '') {
            const n = Number(raw[k]);
            if (!isNaN(n)) { rawChg = n; break; }
          }
        }

        let finalPct = 0, finalChg = 0;
        if (rawPct !== null) {
          finalPct = rawPct;
          if (rawChg !== null) {
            finalChg = rawChg;
          } else if (close > 0) {
            finalChg = +(ltp - close).toFixed(2);
          } else if (ltp > 0) {
            close = +(ltp / (1 + finalPct / 100)).toFixed(2);
            finalChg = +(ltp - close).toFixed(2);
          }
        } else if (close > 0 && ltp > 0) {
          finalChg = +(ltp - close).toFixed(2);
          finalPct = +((finalChg / close) * 100).toFixed(2);
        } else if (rawChg !== null && ltp > 0) {
          finalChg = rawChg;
          close = +(ltp - finalChg).toFixed(2);
          finalPct = close > 0 ? +((finalChg / close) * 100).toFixed(2) : 0;
        }

        if (ltp > 0) {
          session.indicesData[inst.name] = {
            ltp: +Number(ltp).toFixed(2),
            close: close > 0 ? +Number(close).toFixed(2) : (session.indicesData[inst.name]?.close || 0),
            pct: +Number(finalPct).toFixed(2),
            change: +Number(finalChg).toFixed(2),
            updatedAt: Date.now()
          };
        }
      }
    }

    // Update active watchlist quotes safely — NEVER fall back to synthetic simulation highs/lows
    const touchedQuotes = [];
    const nextQuotes = session.watchlist.map((instrument, index) => {
      const prevQ = previous.get(instrumentKey(instrument));
      const fallback = (prevQ && !prevQ.isSimulation) ? prevQ : makeEmptyLiveQuote(instrument, index);
      const raw = lookupRestQuote(resultsByKey, instrument);
      if (!raw) return fallback;
      const nextQ = {
        ...fallback,
        ...quoteFromPayload(raw, fallback, index),
        lastMqttTickAt: prevQ?.lastMqttTickAt || 0,
        lastRestTickAt: Date.now(),
        isSimulation: false,
      };
      touchedQuotes.push(nextQ);
      return nextQ;
    });

    if (!watchlistOnly) {
      // Enrich merged scanner items with live IIFL quote data and volume
      const enrichScannerList = (list) => {
        const enriched = list.map((item) => {
          const inst = findInstrumentBySymbol(item.nseSymbol || item.symbol);
          if (inst) {
            const raw = lookupRestQuote(resultsByKey, inst) || session.scannerQuotesCache.get(String(inst.instrumentId).trim());
            if (raw) {
              const ltp = extract(raw, ['ltp', 'lastPrice', 'lastTradedPrice', 'LastTradedPrice', 'LTP'], item.lastPrice);
              const close = extract(raw, ['PClose', 'pClose', 'close', 'previousClose', 'pcClose', 'Close'], item.prevClose);
              const open = extract(raw, ['open', 'Open', 'OpenPrice'], item.open);
              const high = extract(raw, ['high', 'High', 'HighPrice', 'DayHigh'], item.high);
              const low = extract(raw, ['low', 'Low', 'LowPrice', 'DayLow'], item.low);
              const vol = extract(raw, ['tradedVolume', 'totalQty', 'totalTradedQuantity', 'TotalQty', 'Volume', 'TTQ'], item.tradedVolume || item.volume || 0);
              const pct = close > 0 ? ((ltp - close) / close) * 100 : item.pctChange;

              return {
                ...item,
                symbol: `${inst.symbol.replace(/-EQ$/i, '')}-EQ`,
                companyName: item.companyName || inst.symbol.replace(/-EQ$/i, ''),
                instrumentId: inst.instrumentId,
                lastPrice: ltp,
                prevClose: close,
                open,
                high,
                low,
                pctChange: pct,
                tradedVolume: vol,
                volume: vol,
                updatedAt: Date.now()
              };
            }
          }
          return {
            ...item,
            symbol: `${(item.nseSymbol || item.symbol || '').replace(/-EQ$/i, '')}-EQ`,
            companyName: item.companyName || item.symbol
          };
        });
        enriched.sort((a, b) => Number(b.tradedVolume || b.volume || 0) - Number(a.tradedVolume || a.volume || 0));
        return enriched;
      };

      const enrichedHighs = enrichScannerList(mergedHighsList);
      const enrichedLows = enrichScannerList(mergedLowsList);
      const enrichedGainers = enrichScannerList(cleanGainersList);
      const enrichedLosers = enrichScannerList(cleanLosersList);

      // Compute top market-wide analytics ALWAYS
      session.marketAnalysis.highs = enrichedHighs;
      session.marketAnalysis.lows = enrichedLows;
      session.marketAnalysis.highs_mc = enrichedHighs;
      session.marketAnalysis.lows_mc = enrichedLows;
      session.marketAnalysis.gainers = enrichedGainers;
      session.marketAnalysis.losers = enrichedLosers;
      session.marketAnalysis.volume = realNseData.volume || [];
      session.marketAnalysis.value = realNseData.value || [];
      rebuildScannerIdSet(session);
    }

    session.quotes = nextQuotes;
    rebuildQuoteIndex(session);
    const events = touchedQuotes.length > 0 ? updateActionWatch(session, touchedQuotes) : [];
    if (!rateLimited && rateLimitBackoffMs > 0) {
      rateLimitBackoffMs = Math.max(0, rateLimitBackoffMs - 100);
    }
    if (!rateLimited && results.length > 0) {
      session.lastError = null;
    }
    return { success: true, events, touchedQuotes };
  } catch (error) {
    const isRateLimit = error.response?.status === 429 || error.response?.data?.message?.toLowerCase().includes('rate limit');
    if (isRateLimit) {
      rateLimitBackoffMs = Math.min((rateLimitBackoffMs || 500) * 2, 5000);
      console.warn(`[IIFL RATE LIMIT] ⚠️ IIFL rate limit reached. Backing off ${rateLimitBackoffMs}ms to protect server IP.`);
      session.lastError = `IIFL Rate limit active (${rateLimitBackoffMs}ms throttling)`;
    } else if (error.response?.status === 401 || error.response?.status === 403) {
      clearSession(session, 'IIFL session expired. Sign in again to continue live data.');
      advanceSimulation(session);
    } else {
      session.lastError = 'IIFL market data request failed: ' + (error.response?.data?.message || error.message);
    }
    return { success: false, events: [], touchedQuotes: [] };
  } finally {
    inFlightQuotesMap.delete(sessionId);
  }
}

// ---------------------------------------------------------------------------
// Enhanced simulation — syncs scraped market data and active quotes
// ---------------------------------------------------------------------------
function advanceSimulation(session) {
  const realNseData = nseScraper.getNSEMarketWideData();
  const highsMcList = realNseData.highs_mc || [];
  const highsNseList = realNseData.highs || [];
  const lowsMcList = realNseData.lows_mc || [];
  const lowsNseList = realNseData.lows || [];

  const mergedHighsMap = new Map();
  highsMcList.forEach((item) => {
    const symKey = String(item.nseSymbol || item.symbol || '').replace(/-EQ$/i, '').toUpperCase().trim();
    if (symKey && !mergedHighsMap.has(symKey)) mergedHighsMap.set(symKey, { ...item, symbol: `${symKey}-EQ` });
  });
  highsNseList.forEach((item) => {
    const symKey = String(item.nseSymbol || item.symbol || '').replace(/-EQ$/i, '').toUpperCase().trim();
    if (symKey && !mergedHighsMap.has(symKey)) mergedHighsMap.set(symKey, { ...item, symbol: `${symKey}-EQ` });
  });

  const mergedLowsMap = new Map();
  lowsMcList.forEach((item) => {
    const symKey = String(item.nseSymbol || item.symbol || '').replace(/-EQ$/i, '').toUpperCase().trim();
    if (symKey && !mergedLowsMap.has(symKey)) mergedLowsMap.set(symKey, { ...item, symbol: `${symKey}-EQ` });
  });
  lowsNseList.forEach((item) => {
    const symKey = String(item.nseSymbol || item.symbol || '').replace(/-EQ$/i, '').toUpperCase().trim();
    if (symKey && !mergedLowsMap.has(symKey)) mergedLowsMap.set(symKey, { ...item, symbol: `${symKey}-EQ` });
  });

  const mergedHighs = Array.from(mergedHighsMap.values());
  mergedHighs.sort((a, b) => Number(b.tradedVolume || b.volume || 0) - Number(a.tradedVolume || a.volume || 0));

  const mergedLows = Array.from(mergedLowsMap.values());
  mergedLows.sort((a, b) => Number(b.tradedVolume || b.volume || 0) - Number(a.tradedVolume || a.volume || 0));

  const cleanGainersList = (realNseData.gainers || []).map(item => {
    const nseSym = item.nseSymbol || nseMaster.resolveNSESymbol(item.companyName || item.symbol) || String(item.symbol || '').replace(/-EQ$/i, '');
    return { ...item, nseSymbol: nseSym, symbol: `${nseSym}-EQ` };
  });
  cleanGainersList.sort((a, b) => Number(b.tradedVolume || b.volume || 0) - Number(a.tradedVolume || a.volume || 0));

  const cleanLosersList = (realNseData.losers || []).map(item => {
    const nseSym = item.nseSymbol || nseMaster.resolveNSESymbol(item.companyName || item.symbol) || String(item.symbol || '').replace(/-EQ$/i, '');
    return { ...item, nseSymbol: nseSym, symbol: `${nseSym}-EQ` };
  });
  cleanLosersList.sort((a, b) => Number(b.tradedVolume || b.volume || 0) - Number(a.tradedVolume || a.volume || 0));

  session.marketAnalysis.highs = mergedHighs;
  session.marketAnalysis.lows = mergedLows;
  session.marketAnalysis.highs_mc = mergedHighs;
  session.marketAnalysis.lows_mc = mergedLows;
  session.marketAnalysis.gainers = cleanGainersList;
  session.marketAnalysis.losers = cleanLosersList;
  session.marketAnalysis.volume = realNseData.volume || [];
  session.marketAnalysis.value = realNseData.value || [];

  // Sync any scraped live market data directly into session.quotes for watched scrips
  const allScraped = [...mergedHighs, ...mergedLows, ...cleanGainersList, ...cleanLosersList];
  const scrapedBySym = new Map(allScraped.map(s => [String(s.symbol || s.nseSymbol || '').replace(/-EQ$/i, '').toUpperCase().trim(), s]));

  session.quotes = session.watchlist.map((inst, idx) => {
    const existing = session.quotes?.[idx] || makeSimulationQuote(inst, idx);
    const cleanSym = String(inst.symbol || '').replace(/-EQ$/i, '').toUpperCase().trim();
    const scraped = scrapedBySym.get(cleanSym);
    if (scraped && scraped.lastPrice > 0) {
      return {
        ...existing,
        lastPrice: scraped.lastPrice,
        pctChange: scraped.pctChange ?? existing.pctChange,
        close: scraped.prevClose || existing.close,
        open: scraped.open || existing.open,
        high: Math.max(existing.high || 0, scraped.high || scraped.lastPrice),
        low: Math.min(existing.low || scraped.lastPrice, scraped.low || scraped.lastPrice),
        tradedVolume: scraped.tradedVolume || existing.tradedVolume,
        week52High: scraped.week52High || existing.week52High,
        week52Low: scraped.week52Low || existing.week52Low,
        updatedAt: new Date().toISOString(),
      };
    }
    return existing;
  });

  rebuildScannerIdSet(session);

  if (session.mode !== 'LIVE') {
    if (nseVolumeRecords.length === 0 && knownInstruments.size > 0) {
      rebuildNseVolumeUniverse(session);
    } else if (nseVolumeRecords.length > 0 && session.wsClients?.size > 0) {
      let hasVolViewer = false;
      for (const ws of session.wsClients) {
        if (ws.readyState === 1 && ws.volumeView?.active) { hasVolViewer = true; break; }
      }
      if (hasVolViewer) {
        // Light simulation drift on 25 records when offline UI viewer is open
        for (let k = 0; k < 25; k++) {
          const rec = nseVolumeSorted[Math.floor(Math.random() * Math.min(200, nseVolumeSorted.length))];
          if (!rec) continue;
          const step = Math.floor(15000 + Math.random() * 120000);
          rec.tradedVolume = (rec.tradedVolume || 0) + step;
          const driftPct = +(Math.min(18, Math.max(-18, rec.pctChange + (Math.random() - 0.48) * 0.2))).toFixed(2);
          rec.pctChange = driftPct;
          rec.lastPrice = +(Math.max(1, (rec.close || rec.lastPrice || 100) * (1 + driftPct / 100))).toFixed(2);
          rec.turnover = rec.lastPrice * rec.tradedVolume;
          rec.updatedAtMs = Date.now();
        }
        nseVolumeDirty = true;
      }
    }
  }

  return [];
}

// ---------------------------------------------------------------------------
// Contract file search (instrument discovery)
// ---------------------------------------------------------------------------
function contractRows(payload) {
  if (Array.isArray(payload)) return payload;
  if (Array.isArray(payload?.result)) return payload.result;
  if (Array.isArray(payload?.data)) return payload.data;
  if (Array.isArray(payload?.instruments)) return payload.instruments;
  return [];
}

function normaliseContract(row, code, index) {
  const instrumentId = row.instrumentId ?? row.instrumentID ?? row.InstrumentId ?? row.InstrumentID ?? row.exchangeInstrumentId ?? row.exchangeInstrumentID ?? row.ExchangeInstrumentId ?? row.ExchangeInstrumentID ?? row.token ?? row.Token ?? row.securityId ?? row.securityID ?? row.SecurityId ?? row.SecurityID;
  const rawSymbol = row.symbol ?? row.Symbol ?? row.tradingSymbol ?? row.TradingSymbol ?? row.tradingSymbolName ?? row.TradingSymbolName ?? row.scripName ?? row.ScripName ?? row.name ?? row.Name ?? row.displayName ?? row.DisplayName;
  if (!instrumentId || !rawSymbol) return null;
  
  const symbol = String(rawSymbol).trim().toUpperCase();
  const cleanSym = symbol.replace(/-(EQ|BE|SM|ST|BZ|E1|E2)$/i, '').trim();
  const companyName = nseMaster.getCompanyName(cleanSym) || nseMaster.getCompanyName(symbol);
  const displayName = companyName || String(row.formattedInstrumentName ?? row.displayName ?? row.name ?? row.scripName ?? row.companyName ?? row.CompanyName ?? symbol).trim();

  const instrument = {
    instrumentId: String(instrumentId),
    symbol: symbol,
    exchange: code,
    segment: segmentLabel(code),
    displayName: displayName || symbol,
    basePrice: number(row.lastPrice ?? row.close ?? row.strikePrice, 100 + ((index + 1) * 17)),
  };
  knownInstruments.set(instrumentKey(instrument), instrument);
  return instrument;
}

const CONTRACTS_DISK_CACHE = path.join(__dirname, 'contracts_cache.json');

function loadContractsFromDisk() {
  try {
    if (fs.existsSync(CONTRACTS_DISK_CACHE)) {
      const data = JSON.parse(fs.readFileSync(CONTRACTS_DISK_CACHE, 'utf8'));
      for (const [code, list] of Object.entries(data)) {
        if (Array.isArray(list)) {
          list.forEach(inst => {
            knownInstruments.set(instrumentKey(inst), inst);
            if (inst.instrumentId && inst.symbol) {
              nseMaster.mapInstrumentId(inst.instrumentId, inst.symbol, inst.displayName);
            }
          });
          contractCache.set(code, { at: Date.now(), instruments: list });
        }
      }
      console.log(`[IIFL Catalog] ✅ Loaded ${knownInstruments.size} instruments from local disk cache.`);
    }
  } catch (e) {
    console.warn('[IIFL Catalog] ⚠️ Could not load contracts from disk:', e.message);
  }
}

loadContractsFromDisk();

function syncCatalogWithNSEMaster() {
  let updatedCount = 0;
  for (const inst of knownInstruments.values()) {
    const cleanSym = String(inst.symbol || '').replace(/-(EQ|BE|SM|ST|BZ|E1|E2|N[1-9]|RR)$/i, '').trim();
    const companyName = nseMaster.getCompanyName(cleanSym) || nseMaster.getCompanyName(inst.symbol);
    if (companyName && (!inst.displayName || inst.displayName === inst.symbol)) {
      inst.displayName = companyName;
      updatedCount++;
    }
  }
  searchIndexDirty = true;
  return updatedCount;
}

async function contractsFor(code, forceRefresh = false) {
  const cached = contractCache.get(code);
  if (!forceRefresh && cached && Date.now() - cached.at < CONTRACT_CACHE_MS && cached.instruments.length > 0) return cached.instruments;
  try {
    const response = await axios.get(`${CONFIG.apiBaseUrl}/contractfiles/${code}.json`, { 
      timeout: 30000,
      headers: {
        'Accept': 'application/json, text/plain, */*',
        'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36'
      }
    });
    const instruments = contractRows(response.data).map((row, index) => normaliseContract(row, code, index)).filter(Boolean);
    if (instruments.length > 0) {
      contractCache.set(code, { at: Date.now(), instruments });
      instruments.forEach(inst => {
        knownInstruments.set(instrumentKey(inst), inst);
        if (inst.instrumentId && inst.symbol) {
          nseMaster.mapInstrumentId(inst.instrumentId, inst.symbol, inst.displayName);
        }
      });
      syncCatalogWithNSEMaster();
      try {
        let toSave = {};
        if (fs.existsSync(CONTRACTS_DISK_CACHE)) {
          try { toSave = JSON.parse(fs.readFileSync(CONTRACTS_DISK_CACHE, 'utf8')); } catch (_) {}
        }
        for (const [k, v] of contractCache.entries()) toSave[k] = v.instruments;
        toSave[code] = instruments;
        fs.writeFileSync(CONTRACTS_DISK_CACHE, JSON.stringify(toSave), 'utf8');
      } catch (_) {}
    }
    return instruments;
  } catch (error) {
    console.warn(`[IIFL Catalog] ⚠️ Could not download ${code}.json (${error.message}). Using local cache.`);
    return cached?.instruments || [];
  }
}

// Pre-indexed catalog state for O(1) symbol resolution and <5ms search response times
const SERIES_PRIORITY = ['-EQ', '-BE', '-SM', '-ST', '-BZ', '-E1', '-E2', ''];
const CLEAN_SYM_REGEX = /-(EQ|BE|SM|ST|BZ|E1|E2|N[1-9]|RR)$/i;
let instrumentsByExchangeExactSym = new Map();
let instrumentsByExchangeCleanSym = new Map();
let instrumentsByAnyCleanSym = new Map();
let searchableCatalogEntries = [];
let cachedCatalogJson = null;
let indexedInstrumentsSize = -1;
let searchIndexDirty = true;

function suffixRank(rawSym, cleanSym) {
  for (let i = 0; i < SERIES_PRIORITY.length; i++) {
    if (rawSym === cleanSym + SERIES_PRIORITY[i]) return i;
  }
  return SERIES_PRIORITY.length;
}

function rebuildInstrumentSearchIndex() {
  const byExExact = new Map();
  const byExClean = new Map();
  const byAnyClean = new Map();
  const entries = [];
  const seenKeys = new Set();

  const indexInst = (inst) => {
    if (!inst) return;
    const key = instrumentKey(inst);
    if (seenKeys.has(key)) return;
    seenKeys.add(key);

    const ex = String(inst.exchange || 'NSEEQ').toUpperCase().trim();
    const sym = String(inst.symbol || '').toUpperCase().trim();
    const cleanSym = sym.replace(CLEAN_SYM_REGEX, '').trim();
    const name = String(inst.displayName || inst.symbol || '').toUpperCase().trim();
    const id = String(inst.instrumentId || '').trim();

    entries.push({ inst, key, ex, sym, cleanSym, name, id });

    if (!sym) return;
    const exactKey = `${ex}:${sym}`;
    if (!byExExact.has(exactKey)) byExExact.set(exactKey, inst);

    const rank = suffixRank(sym, cleanSym);
    const exCleanKey = `${ex}:${cleanSym}`;
    const prevEx = byExClean.get(exCleanKey);
    if (!prevEx || rank < prevEx.rank) {
      byExClean.set(exCleanKey, { inst, rank });
    }

    const prevAny = byAnyClean.get(cleanSym);
    // Prefer NSEEQ on ties when no preferred exchange is given
    if (!prevAny || rank < prevAny.rank || (rank === prevAny.rank && ex === 'NSEEQ' && prevAny.ex !== 'NSEEQ')) {
      byAnyClean.set(cleanSym, { inst, rank, ex });
    }
  };

  for (const inst of knownInstruments.values()) indexInst(inst);
  for (const inst of STATIC_CATALOG) indexInst(inst);

  instrumentsByExchangeExactSym = byExExact;
  instrumentsByExchangeCleanSym = new Map(Array.from(byExClean.entries(), ([k, v]) => [k, v.inst]));
  instrumentsByAnyCleanSym = new Map(Array.from(byAnyClean.entries(), ([k, v]) => [k, v.inst]));
  searchableCatalogEntries = entries;
  cachedCatalogJson = null;
  indexedInstrumentsSize = knownInstruments.size;
  searchIndexDirty = false;
}

function ensureSearchIndex() {
  if (searchIndexDirty || knownInstruments.size !== indexedInstrumentsSize) {
    rebuildInstrumentSearchIndex();
  }
}

async function searchInstruments(exchange, segment, query) {
  const needle = String(query || '').trim().toUpperCase();
  if (!needle) return [];

  ensureSearchIndex();

  const requestedExchange = String(exchange || 'ALL').toUpperCase();
  const requestedSegment = String(segment || 'Equity').toUpperCase();
  const codes = requestedExchange === 'ALL'
    ? (requestedSegment === 'ALL' ? ['NSEEQ', 'BSEEQ', 'NSEFO', 'BSEFO'] : ['NSE', 'BSE'].map((value) => exchangeCode(value, segment)))
    : (requestedSegment === 'ALL' ? [exchangeCode(exchange, 'Equity'), exchangeCode(exchange, 'F&O')] : [exchangeCode(exchange, segment)]);
  const codeSet = new Set(codes);

  const matches = [];
  const seen = new Set();

  // 1 & 2. Single fast scan over pre-normalized knownInstruments + STATIC_CATALOG (zero per-row regexes)
  for (const entry of searchableCatalogEntries) {
    if (!codeSet.has(entry.ex)) continue;
    if (
      entry.sym.includes(needle) ||
      entry.cleanSym.includes(needle) ||
      entry.name.includes(needle) ||
      entry.id === needle ||
      entry.id.includes(needle)
    ) {
      seen.add(entry.key);
      matches.push(entry);
    }
  }

  // 3. O(1)-indexed lookup across freshly downloaded NSE Master listings for newly released stocks
  const wantNse = codeSet.has('NSEEQ') || codeSet.has('NSE');
  const wantBse = codeSet.has('BSEEQ') || codeSet.has('BSE');
  if (wantNse || wantBse) {
    const nseSymbols = nseMaster.getAllSymbols();
    for (const listing of nseSymbols) {
      if (!listing || !listing.symbol) continue;
      const sym = String(listing.symbol).toUpperCase().trim();
      const name = String(listing.companyName || '').toUpperCase().trim();
      if (!sym.includes(needle) && !name.includes(needle)) continue;

      if (wantNse) {
        const existingNse = findInstrumentBySymbol(sym, 'NSEEQ', false);
        if (existingNse) {
          const key = instrumentKey(existingNse);
          if (!seen.has(key)) {
            seen.add(key);
            if (listing.companyName && (!existingNse.displayName || existingNse.displayName === existingNse.symbol)) {
              existingNse.displayName = listing.companyName;
            }
            const symU = String(existingNse.symbol || '').toUpperCase();
            matches.push({
              inst: existingNse,
              key,
              ex: String(existingNse.exchange || 'NSEEQ').toUpperCase(),
              sym: symU,
              cleanSym: symU.replace(CLEAN_SYM_REGEX, '').trim(),
              name: String(existingNse.displayName || existingNse.symbol || '').toUpperCase(),
              id: String(existingNse.instrumentId || '').trim(),
            });
          }
        }
      }

      if (wantBse) {
        const existingBse = findInstrumentBySymbol(sym, 'BSEEQ', false);
        if (existingBse) {
          const key = instrumentKey(existingBse);
          if (!seen.has(key)) {
            seen.add(key);
            if (listing.companyName && (!existingBse.displayName || existingBse.displayName === existingBse.symbol)) {
              existingBse.displayName = listing.companyName;
            }
            const symU = String(existingBse.symbol || '').toUpperCase();
            matches.push({
              inst: existingBse,
              key,
              ex: String(existingBse.exchange || 'BSEEQ').toUpperCase(),
              sym: symU,
              cleanSym: symU.replace(CLEAN_SYM_REGEX, '').trim(),
              name: String(existingBse.displayName || existingBse.symbol || '').toUpperCase(),
              id: String(existingBse.instrumentId || '').trim(),
            });
          }
        }
      }
    }
  }

  // 4. Bucketed multi-level scoring: sorts only the lowest score tiers needed for top 25
  const buckets = [[], [], [], [], [], [], [], [], []]; // scores 0,10,20,30,40,50,60,70,80 -> index score/10
  for (const m of matches) {
    let tier = 8;
    if (m.id === needle) tier = 0;
    else if (m.cleanSym === needle || m.sym === needle) tier = 1;
    else if (m.sym.startsWith(needle) || m.cleanSym.startsWith(needle)) tier = 2;
    else if (m.name === needle) tier = 3;
    else if (m.name.startsWith(needle)) tier = 4;
    else if (m.name.includes(needle)) tier = 5;
    else if (m.sym.includes(needle)) tier = 6;
    else if (m.id.includes(needle)) tier = 7;
    buckets[tier].push(m);
  }

  const compareWithinTier = (a, b) => {
    if (a.cleanSym !== b.cleanSym) return a.cleanSym.localeCompare(b.cleanSym);
    if (a.ex !== b.ex) {
      if (a.ex === 'NSEEQ') return -1;
      if (b.ex === 'NSEEQ') return 1;
      return a.ex.localeCompare(b.ex);
    }
    return a.sym.localeCompare(b.sym);
  };

  const topResults = [];
  for (const bucket of buckets) {
    if (bucket.length === 0) continue;
    bucket.sort(compareWithinTier);
    for (const m of bucket) {
      topResults.push(m.inst);
      if (topResults.length >= 25) return topResults;
    }
  }

  return topResults;
}

function knownInstrument(exchange, instrumentId) {
  return knownInstruments.get(instrumentKey({ exchange, instrumentId }));
}

function findInstrumentBySymbol(symbol, preferredExchange = null, allowFallback = true) {
  if (!symbol) return null;
  ensureSearchIndex();

  const rawSym = String(symbol).toUpperCase().trim();
  const cleanSym = rawSym.replace(CLEAN_SYM_REGEX, '').trim();
  const resolvedSym = nseMaster.resolveNSESymbol(cleanSym) || nseMaster.resolveNSESymbol(rawSym);
  const resolvedClean = resolvedSym ? String(resolvedSym).toUpperCase().replace(CLEAN_SYM_REGEX, '').trim() : null;

  const targetBases = [];
  if (cleanSym) targetBases.push(cleanSym);
  if (rawSym && rawSym !== cleanSym) targetBases.push(rawSym);
  if (resolvedClean && !targetBases.includes(resolvedClean)) targetBases.push(resolvedClean);

  const exFilter = preferredExchange ? String(preferredExchange).toUpperCase().trim() : null;
  const searchExchanges = exFilter ? [exFilter] : ['NSEEQ', 'BSEEQ'];

  // Pass 1: O(1) exact exchange+suffix lookups
  for (const base of targetBases) {
    for (const suf of SERIES_PRIORITY) {
      const candidateSym = base + suf;
      for (const ex of searchExchanges) {
        const hit = instrumentsByExchangeExactSym.get(`${ex}:${candidateSym}`);
        if (hit) return hit;
      }
    }
  }

  // Pass 2: O(1) clean-symbol fallback within target exchange(s)
  for (const base of targetBases) {
    if (exFilter) {
      const hit = instrumentsByExchangeCleanSym.get(`${exFilter}:${base}`);
      if (hit) return hit;
    } else {
      const hit = instrumentsByAnyCleanSym.get(base);
      if (hit) return hit;
    }
  }

  // Pass 3: optional fallback across any exchange if caller did not restrict strictly
  if (exFilter && allowFallback) {
    return findInstrumentBySymbol(symbol, null, false);
  }

  return null;
}

// ---------------------------------------------------------------------------
// WebSocket — real-time push to browser clients (with backpressure guard)
// ---------------------------------------------------------------------------
function broadcastToSession(session, payload, options = {}) {
  if (!session?.wsClients || session.wsClients.size === 0) return;
  const { priority = false, maxBufferedBytes = 512 * 1024 } = options;

  let hasRecipient = false;
  for (const ws of session.wsClients) {
    if (ws.readyState === 1 && (priority || ws.bufferedAmount <= maxBufferedBytes)) {
      hasRecipient = true;
      break;
    }
  }
  if (!hasRecipient) return;

  const message = JSON.stringify(payload);
  for (const ws of session.wsClients) {
    if (ws.readyState !== 1) continue;
    // Never enqueue routine price ticks / bulk analysis onto a slow/backlogged client;
    // keep the pipe clear so breakout events arrive immediately.
    if (!priority && ws.bufferedAmount > maxBufferedBytes) continue;
    try { ws.send(message); } catch (_) { /* client will be cleaned up on close */ }
  }
}

// ---------------------------------------------------------------------------
// Server-side supervisory & safety-net loop
// - When IIFL Binary MQTT Stream is active: NO redundant full-state tick flood!
//   Runs a gentle (~0.66 RPS) REST safety sweep strictly for quiet/lagging
//   watchlist scrips + stream silence watchdog.
// - When MQTT is offline: polls IIFL REST fallback and pushes compact deltas.
// ---------------------------------------------------------------------------
let isPollingActive = false;
let isTickRunning = false;
let lastScraperAnalysisPushAt = 0;

async function runStreamingTick() {
  if (!isPollingActive) return;
  if (isTickRunning) return;
  isTickRunning = true;

  const startTime = Date.now();
  let streamActiveForAny = false;
  let simulationOnly = true;

  try {
    for (const [, session] of browserSessions) {
      if (session.mode === 'LIVE') {
        simulationOnly = false;
        if (iiflStream && iiflStream.isConnected) {
          streamActiveForAny = true;

          // 1. Watchdog: if no MQTT ticks arrived for > 25s during live market hours, reconnect stream cleanly
          if (isMarketOpen() && session.watchlist?.length > 0) {
            const silentMs = iiflStream.lastQuoteAt ? (Date.now() - iiflStream.lastQuoteAt) : 0;
            if (silentMs > 25000 && Date.now() - (session.lastStreamReconnectAt || 0) > 25000) {
              session.lastStreamReconnectAt = Date.now();
              console.warn(`[IIFL STREAM] ⚠️ Stream silent for ${(silentMs / 1000).toFixed(1)}s during market hours; refreshing stream connection...`);
              iiflStream.disconnect();
              iiflStream = null;
              ensureIIFLStream(session);
            }
          }

          // 2. Gentle REST safety-net sweep (~0.66 RPS) for quiet scrips with no MQTT tick in >= 3s
          await refreshStaleWatchlistViaRest(session);
        } else {
          // Stream disconnected fallback: REST poll & compact delta/breakout push (NO 10,000-row spam)
          const result = await refreshLiveQuotes(session, { watchlistOnly: false });
          if (session.wsClients.size > 0) {
            const events = result.events || [];
            if (events.length > 0) {
              broadcastToSession(session, {
                type: 'action_watch_event',
                events,
                serverEmitMs: Date.now(),
              }, { priority: true });
            }
            const touched = result.touchedQuotes || [];
            if (touched.length > 0) {
              broadcastToSession(session, {
                type: 'delta_batch',
                items: touched.map(q => quoteToDelta(q)),
                serverEmitMs: Date.now(),
              }, { priority: false });
            }
          }
        }
      } else {
        // Simulation mode: lightweight periodic sync
        advanceSimulation(session);
        if (session.wsClients.size > 0) {
          broadcastToSession(session, {
            type: 'simulation_sync',
            quotes: session.quotes,
            marketAnalysis: session.marketAnalysis,
            session: publicSession(session),
            watchlist: publicWatchlist(session),
            timestamp: new Date().toISOString(),
          }, { priority: false });
        }
      }

      // Periodically sync marketAnalysis updates when scraper produces new data (~every 60s)
      if (session.mode === 'LIVE' && session.wsClients.size > 0 && Date.now() - lastScraperAnalysisPushAt > 60000) {
        lastScraperAnalysisPushAt = Date.now();
        scheduleAnalysisBroadcast(session);
      }
    }
  } catch (err) {
    console.error('[STREAMING TICK ERROR]', err.message);
  } finally {
    isTickRunning = false;
    if (isPollingActive) {
      const elapsed = Date.now() - startTime;
      const targetWait = streamActiveForAny
        ? (1500 + rateLimitBackoffMs)
        : simulationOnly
          ? 3000
          : (Math.max(CONFIG.quotePollMs, 800) + rateLimitBackoffMs);
      const nextDelay = Math.max(targetWait - elapsed, 100);
      setTimeout(runStreamingTick, nextDelay);
    }
  }
}

function startPolling() {
  if (isPollingActive) return;
  isPollingActive = true;
  console.log(`⚡ Real-time delta streaming + quiet-scrip safety sweep active (REST fallback interval: ${Math.max(CONFIG.quotePollMs, 800)}ms)`);
  runStreamingTick();
}

// ---------------------------------------------------------------------------
// Express routes
// ---------------------------------------------------------------------------
function sendTerminal(_req, res) {
  res.sendFile(path.join(__dirname, '..', 'frontend', 'index.html'));
}

app.get('/api/session', (req, res) => {
  const session = browserSession(req, res);
  res.json({ ...publicSession(session), watchlist: publicWatchlist(session) });
});

app.get('/api/market-watch', (req, res) => {
  const session = browserSession(req, res);
  res.json(terminalPayload(session));
});

app.post('/api/market-watch/refresh', async (req, res) => {
  const session = browserSession(req, res);
  if (session.mode === 'LIVE') await refreshLiveQuotes(session);
  if (session.mode !== 'LIVE') advanceSimulation(session);
  res.json(terminalPayload(session));
});

app.post('/api/nse/refresh', async (req, res) => {
  const session = browserSession(req, res);
  const result = await nseScraper.scrapeNSE(true);
  if (session.mode === 'LIVE') await refreshLiveQuotes(session, { forceRest: true });
  else advanceSimulation(session);
  scheduleAnalysisBroadcast(session);
  res.json(result);
});

// Manual on-demand trigger to download and replace listings & contracts live
app.all('/api/listings/refresh', async (req, res) => {
  try {
    console.log('[Manual Update] 🔄 Manual trigger received: refreshing NSE & BSE stock listings and IIFL contracts...');
    const nseUpdated = await nseMaster.downloadAndReplaceNSEListings();
    const refreshedNse = await contractsFor('NSEEQ', true);
    if (refreshedNse.length > 0) {
      refreshedNse.forEach(inst => knownInstruments.set(instrumentKey(inst), inst));
    }
    const refreshedBse = await contractsFor('BSEEQ', true);
    if (refreshedBse.length > 0) {
      refreshedBse.forEach(inst => knownInstruments.set(instrumentKey(inst), inst));
    }
    const syncedCount = syncCatalogWithNSEMaster();
    ensureSearchIndex();
    rebuildNseVolumeUniverse();
    if (iiflStream && iiflStream.isConnected) {
      syncStreamSubscriptions(browserSessions.get(GLOBAL_SESSION_ID));
    }
    
    // Check specific scrips for verification
    const jpl = knownInstruments.get('NSEEQ:766830') || findInstrumentBySymbol('JPL');
    const swiggy = findInstrumentBySymbol('SWIGGY');
    const hyundai = findInstrumentBySymbol('HYUNDAI');
    const nseOnBse = knownInstruments.get('BSEEQ:544937') || findInstrumentBySymbol('NSE', 'BSEEQ');
    
    res.json({
      status: 'ok',
      message: 'Successfully refreshed NSE & BSE stock listings and contracts cache.',
      nseListingsCount: nseMaster.getAllSymbols().length,
      catalogSize: knownInstruments.size,
      syncedCompanyNames: syncedCount,
      verifiedScrips: {
        JPL: jpl || null,
        SWIGGY: swiggy || null,
        HYUNDAI: hyundai || null,
        NSE_BSE_544937: nseOnBse || null
      }
    });
  } catch (err) {
    res.status(500).json({ status: 'error', message: err.message });
  }
});

app.post('/api/settings/column-widths', (req, res) => {
  const session = browserSession(req, res);
  const { tab, widths, fullMap } = req.body || {};
  if (!session.columnWidths) session.columnWidths = {};

  if (fullMap && typeof fullMap === 'object') {
    session.columnWidths = { ...session.columnWidths, ...fullMap };
  } else if (tab && widths && typeof widths === 'object') {
    session.columnWidths[tab] = { ...(session.columnWidths[tab] || {}), ...widths };
  }

  saveGlobalState();
  res.json({ status: 'ok', columnWidths: session.columnWidths });
});

app.get('/api/instruments', async (req, res) => {
  const exchange = String(req.query.exchange || 'NSE');
  const segment = String(req.query.segment || 'Equity');
  const query = String(req.query.q || '').slice(0, 48);
  const instruments = await searchInstruments(exchange, segment, query);
  res.json({ exchange, segment, instruments: instruments.map(publicInstrument) });
});

app.get('/api/instruments/catalog', (req, res) => {
  ensureSearchIndex();
  if (!cachedCatalogJson) {
    const instruments = Array.from(knownInstruments.values()).map(publicInstrument);
    cachedCatalogJson = JSON.stringify({ count: instruments.length, instruments });
  }
  res.type('application/json').send(cachedCatalogJson);
});

// ---------------------------------------------------------------------------
// INDICES — Nifty 50, Sensex, Bank Nifty — real-time from IIFL
// 1. The Master Symbol Dictionary for strict resolution
const TERMINAL_INDEX_MAP = {
  "nifty": {
    displayLabel: "NIFTY 50",
    googleFinanceToken: "INDEXNSE:NIFTY_50",
    tradingViewToken: "NSE:NIFTY",
    yahooToken: "^NSEI",
    iiflPayload: {
      exchangeSegment: "INDICES",
      exchangeInstrumentID: 26000
    },
    simBase: 24836, simClose: 24700
  },
  "sensex": {
    displayLabel: "BSE SENSEX",
    googleFinanceToken: "INDEXBOM:SENSEX",
    tradingViewToken: "BSE:SENSEX",
    yahooToken: "^BSESN",
    iiflPayload: {
      exchangeSegment: "INDICES",
      exchangeInstrumentID: 10001
    },
    simBase: 81523, simClose: 81100
  },
  "banknifty": {
    displayLabel: "BANK NIFTY",
    googleFinanceToken: "INDEXNSE:NIFTY_BANK",
    tradingViewToken: "NSE:BANKNIFTY",
    yahooToken: "^NSEBANK",
    iiflPayload: {
      exchangeSegment: "INDICES",
      exchangeInstrumentID: 26009
    },
    simBase: 56200, simClose: 55900
  },
  "nasdaq": {
    displayLabel: "NASDAQ",
    googleFinanceToken: "INDEXNASDAQ:.IXIC",
    tradingViewToken: "NASDAQ:IXIC",
    yahooToken: "^IXIC",
    iiflPayload: null, // Fetched from Yahoo Finance, not IIFL
    simBase: 17800, simClose: 17750
  }
};

// Keep simulated index values in memory so they drift smoothly
const indexSimState = Object.fromEntries(
  Object.entries(TERMINAL_INDEX_MAP).map(([key, data]) => [key, { ltp: data.simBase, close: data.simClose }])
);

app.get('/api/analysis/refresh', async (req, res) => {
  const session = browserSession(req, res);
  const tab = String(req.query.tab || 'high');
  
  if (tab === 'high' || tab === 'low') {
    await nseScraper.scrapeMoneycontrol52W();
    await nseScraper.scrapeNSE();
  } else if (tab === 'gainers' || tab === 'losers') {
    await nseScraper.scrapeMoneycontrolGainersLosers();
  } else if (tab === 'traded' || tab === 'quantity') {
    await nseScraper.scrapeNSE();
  }
  
  if (session.mode === 'LIVE') {
    await refreshLiveQuotes(session);
  } else {
    advanceSimulation(session);
  }

  res.json(session.marketAnalysis);
});

app.get('/api/volume-scanner', (req, res) => {
  const session = browserSession(req, res);
  const page = Math.max(0, Number(req.query.page) || 0);
  const limit = Math.max(1, Math.min(Number(req.query.limit) || 50, 100));
  const q = String(req.query.q || '').slice(0, 32);
  const forceSeed = req.query.refresh === '1' || req.query.refresh === 'true';

  if (session.mode === 'LIVE' && session.accessToken && (forceSeed || (nseVolumeSeededAt === 0 && !nseVolumeSeedInFlight))) {
    seedNseVolumeViaRest(session, forceSeed).catch(() => {});
  }

  res.json(getVolumeScannerPage(session, page, limit, q));
});

// Utility: Fetch IIFL INDICES.json to dynamically resolve SENSEX token
async function fetchSensexToken() {
  try {
    const res = await axios.get('https://api.iiflcapital.com/v1/contractfiles/INDICES.json', { timeout: 15000 });
    const sensex = res.data.find(i => i.underlyingInstrumentName && i.underlyingInstrumentName.includes('SENSEX'));
    if (sensex && sensex.instrumentId) {
      TERMINAL_INDEX_MAP['sensex'].iiflPayload = {
        exchange: sensex.exchange || 'BSEEQ',           // for marketquotes payload
        exchangeSegment: 'INDICES',                      // kept for reference
        exchangeInstrumentID: parseInt(sensex.instrumentId, 10),
        instrumentId: sensex.instrumentId               // string form for marketquotes
      };
      console.log(`[INDICES] Dynamically resolved SENSEX IIFL Token: ${sensex.instrumentId} (${sensex.exchange})`);
    }
  } catch (err) {
    console.error('[INDICES] Failed to fetch dynamic SENSEX token, falling back to static config:', err.message);
  }
}

// Utility: Fetch all indices concurrently from Yahoo Finance proxy
async function fetchYahooIndices() {
  const targets = [
    { symbol: '^NSEI', name: 'nifty' },
    { symbol: '^BSESN', name: 'sensex' },
    { symbol: '^NSEBANK', name: 'banknifty' },
    { symbol: '^IXIC', name: 'nasdaq' }
  ];

  const fetchPromises = targets.map(async ({ symbol, name }) => {
    try {
      const res = await axios.get(`https://query1.finance.yahoo.com/v8/finance/chart/${symbol}`, { 
        timeout: 5000,
        headers: {
          'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36'
        }
      });
      const meta = res.data?.chart?.result?.[0]?.meta;
      if (meta && meta.regularMarketPrice && meta.chartPreviousClose) {
        return { 
          name, 
          ltp: meta.regularMarketPrice, 
          close: meta.chartPreviousClose 
        };
      }
    } catch (err) {}
    return null;
  });

  const results = await Promise.all(fetchPromises);
  return results.filter(Boolean);
}

app.get('/api/indices/debug', async (req, res) => {
  res.json({ message: "Legacy debug endpoint disabled." });
});

app.get('/api/indices', async (req, res) => {
  const session = browserSession(req, res);

  // Always fetch Yahoo to get reliable previous close baselines
  const yahooData = await fetchYahooIndices();
  const getYahoo = (name) => yahooData.find(y => y.name === name);

  if (session.accessToken) {
    const iiflIndexInstruments = ['nifty', 'banknifty', 'sensex'];
    const indices = [];
    const cachedIndicesData = session.indicesData || {};

    for (const name of iiflIndexInstruments) {
      const liveData = cachedIndicesData[name];
      const data = TERMINAL_INDEX_MAP[name];
      const yData = getYahoo(name);

      const ltp = liveData?.ltp || yData?.ltp || data.simBase;
      const cl = (liveData?.close > 0 ? liveData.close : null) || (yData?.close > 0 ? yData.close : null) || data.simClose;

      let chg, pct;
      if (liveData?.change !== null && liveData?.change !== undefined && liveData?.pct !== null && liveData?.pct !== undefined) {
        chg = +Number(liveData.change).toFixed(2);
        pct = +Number(liveData.pct).toFixed(2);
      } else if (cl > 0) {
        chg = +(ltp - cl).toFixed(2);
        pct = +((chg / cl) * 100).toFixed(2);
      } else {
        chg = 0;
        pct = 0;
      }

      indices.push({ name, ltp: +ltp.toFixed(2), change: chg, pct, live: true });
    }

    const nasdaqData = getYahoo('nasdaq');
    if (nasdaqData) {
      const chg = +(nasdaqData.ltp - nasdaqData.close).toFixed(2);
      const pct = nasdaqData.close > 0 ? +((chg / nasdaqData.close) * 100).toFixed(2) : 0;
      indices.push({ name: 'nasdaq', ltp: +nasdaqData.ltp.toFixed(2), change: chg, pct, live: true });
    }

    return res.json({ success: true, mode: 'LIVE', indices });
  }

  // Fallback: use Yahoo Finance data directly (no random simulation)
  const indices = Object.entries(TERMINAL_INDEX_MAP).map(([name, data]) => {
    const yData = getYahoo(name);
    if (yData) {
      const chg = +(yData.ltp - yData.close).toFixed(2);
      const pct = yData.close > 0 ? +((chg / yData.close) * 100).toFixed(2) : 0;
      return { name, ltp: +yData.ltp.toFixed(2), change: chg, pct, live: true };
    }
    // If Yahoo also failed, return static baseline with no drift
    return { name, ltp: data.simBase, change: 0, pct: 0, live: false };
  });

  res.json({ success: true, live: false, indices });
});

app.get('/api/watchlist', (req, res) => {
  const session = browserSession(req, res);
  res.json(terminalPayload(session));
});

app.post('/api/watchlist', (req, res) => {
  const session = browserSession(req, res);
  const { exchange, instrumentId, symbol, basePrice, segment, displayName } = req.body;
  if (!instrumentId || !exchange) return res.status(400).json({ message: 'Missing scrip identifiers.' });

  const key = instrumentKey({ exchange, instrumentId });
  if (session.watchlist.some((instrument) => instrumentKey(instrument) === key)) return res.status(400).json({ message: 'Scrip already in watchlist.' });

  const next = makeInstrument([symbol || 'UNKNOWN', instrumentId, basePrice || 100, exchange, segment || 'Equity', displayName]);
  session.watchlist.push(next);
  session.quotes.push(session.mode === 'LIVE' ? makeEmptyLiveQuote(next, session.watchlist.length - 1) : makeSimulationQuote(next, session.watchlist.length - 1));
  session.watchlistVersion = (session.watchlistVersion || 0) + 1;
  rebuildQuoteIndex(session);
  saveGlobalState();

  // Real-time stream subscription for the added scrip
  if (iiflStream && iiflStream.isConnected) {
    const ex = (exchange || 'NSEEQ').toLowerCase();
    iiflStream.subscribe([`${ex}/${String(instrumentId).trim()}`]);
  }

  // Instant 0ms compact response to client (omits multi-MB actionWatch/marketAnalysis snapshots)
  res.status(201).json(watchlistPayload(session));

  // Broadcast compact watchlist delta to synced tabs cleanly & fetch initial live quote in background
  broadcastToSession(session, { type: 'watchlist', watchlistVersion: session.watchlistVersion, quotes: session.quotes, watchlist: publicWatchlist(session), session: publicSession(session), serverTimeMs: Date.now() }, { priority: true });
  if (session.mode === 'LIVE') {
    fetchSingleWatchlistQuote(session, next).catch(() => {});
  }
});

app.delete('/api/watchlist/:exchange/:instrumentId', (req, res) => {
  const session = browserSession(req, res);
  const key = instrumentKey({ exchange: req.params.exchange, instrumentId: req.params.instrumentId });
  const index = session.watchlist.findIndex((instrument) => instrumentKey(instrument) === key);
  if (index < 0) return res.status(404).json({ message: 'That scrip is not in this watchlist.' });
  session.watchlist.splice(index, 1);
  session.quotes.splice(index, 1);
  session.intradayRanges.delete(key);
  session.watchlistVersion = (session.watchlistVersion || 0) + 1;
  rebuildQuoteIndex(session);
  saveGlobalState();

  // Unsubscribe from real-time binary stream ONLY if not part of live NSE Volume Universe
  if (iiflStream && iiflStream.isConnected) {
    const rawEx = String(req.params.exchange || 'NSEEQ').toUpperCase().trim();
    const idStr = String(req.params.instrumentId || '').trim();
    if (!(rawEx === 'NSEEQ' && nseVolumeById.has(idStr))) {
      iiflStream.unsubscribe([`${rawEx.toLowerCase()}/${idStr}`]);
    }
  }

  // Notify WebSocket clients with compact payload
  broadcastToSession(session, { type: 'watchlist', watchlistVersion: session.watchlistVersion, quotes: session.quotes, watchlist: publicWatchlist(session), session: publicSession(session), serverTimeMs: Date.now() }, { priority: true });
  res.json(watchlistPayload(session));
});

// Debug endpoint to fetch live raw IIFL payload directly
app.get('/api/debug-quotes', async (req, res) => {
  const session = browserSession(req, res);
  if (session.mode !== 'LIVE') return res.status(400).json({ error: 'Not in LIVE mode. Authenticate with IIFL first.' });
  try {
    const payload = session.watchlist.map(({ exchange, instrumentId }) => ({ exchange, instrumentId }));
    const response = await axios.post(`${CONFIG.apiBaseUrl}/marketdata/marketquotes`, payload, {
      headers: { 'Content-Type': 'application/json', Authorization: `Bearer ${session.accessToken}` }, timeout: 15000,
    });
    res.json({ request: payload, response: response.data });
  } catch (error) {
    res.status(500).json({ error: error.message, details: error.response?.data });
  }
});

app.post('/api/watchlist/reorder', (req, res) => {
  const session = browserSession(req, res);
  const keys = req.body.keys || [];
  if (!Array.isArray(keys)) return res.status(400).json({ message: 'Expected an array of keys.' });

  const watchMap = new Map(session.watchlist.map((i) => [instrumentKey(i), i]));
  const quoteMap = new Map(session.quotes.map((q) => [instrumentKey(q), q]));

  const nextWatchlist = [];
  const nextQuotes = [];

  for (const k of keys) {
    if (watchMap.has(k)) {
      nextWatchlist.push(watchMap.get(k));
      nextQuotes.push(quoteMap.get(k));
      watchMap.delete(k);
      quoteMap.delete(k);
    }
  }

  // Append any missing ones (in case frontend missed something)
  for (const [k, i] of watchMap.entries()) {
    nextWatchlist.push(i);
    nextQuotes.push(quoteMap.get(k));
  }

  session.watchlist = nextWatchlist;
  session.quotes = nextQuotes;
  session.watchlistVersion = (session.watchlistVersion || 0) + 1;
  rebuildQuoteIndex(session);
  saveGlobalState();

  // Notify WebSocket clients
  broadcastToSession(session, { type: 'watchlist', watchlistVersion: session.watchlistVersion, quotes: session.quotes, watchlist: publicWatchlist(session), session: publicSession(session), serverTimeMs: Date.now() }, { priority: true });
  res.json(watchlistPayload(session));
});

function parseIIFLHistoricalCandles(rawResult, isIntraday) {
  if (!Array.isArray(rawResult)) return [];
  const candles = [];
  for (const c of rawResult) {
    let t, o, h, l, cl;
    if (Array.isArray(c)) {
      t = c[0]; o = c[1]; h = c[2]; l = c[3]; cl = c[4];
    } else if (typeof c === 'string') {
      const parts = c.split(',');
      if (parts.length >= 5) {
        t = parts[0]; o = parts[1]; h = parts[2]; l = parts[3]; cl = parts[4];
      } else continue;
    } else if (c && typeof c === 'object') {
      t = c.time ?? c.Time ?? c.Date ?? c.date ?? c.Timestamp ?? c.timestamp;
      o = c.open ?? c.Open;
      h = c.high ?? c.High;
      l = c.low ?? c.Low;
      cl = c.close ?? c.Close;
    } else continue;

    const rawTimeStr = String(t || '');
    let dateObj;
    if (/^\d+$/.test(rawTimeStr)) {
      const num = Number(rawTimeStr);
      dateObj = new Date(num > 2000000000 ? num : num * 1000);
    } else {
      dateObj = new Date(rawTimeStr.includes('T') ? rawTimeStr : rawTimeStr.replace(' ', 'T'));
    }

    if (isNaN(dateObj.getTime())) continue;

    const timeVal = isIntraday ? Math.floor(dateObj.getTime() / 1000) : dateObj.toISOString().split('T')[0];
    const openNum = Number(o);
    const highNum = Number(h);
    const lowNum = Number(l);
    const closeNum = Number(cl);

    if (Number.isFinite(openNum) && Number.isFinite(highNum) && Number.isFinite(lowNum) && Number.isFinite(closeNum)) {
      candles.push({ time: timeVal, open: openNum, high: highNum, low: lowNum, close: closeNum });
    }
  }
  return candles;
}

app.get('/api/chart/:exchange/:instrumentId', async (req, res) => {
  const session = browserSession(req, res);
  const { exchange, instrumentId } = req.params;
  const { timeframe } = req.query; // '1D', '1M', '1Y', '10Y', '20Y'

  // Build IIFL date strings in "dd-MMM-yyyy" format (e.g. "19-Sep-2024")
  const fmtIIFLDate = (d) => {
    const months = ['Jan','Feb','Mar','Apr','May','Jun','Jul','Aug','Sep','Oct','Nov','Dec'];
    return `${String(d.getDate()).padStart(2,'0')}-${months[d.getMonth()]}-${d.getFullYear()}`;
  };

  const end = new Date();
  const start = new Date();
  let interval; // IIFL interval string

  switch(timeframe) {
    case '1D':
      start.setDate(end.getDate() - 1);
      interval = '5 minutes';
      break;
    case '1M':
      start.setMonth(end.getMonth() - 1);
      interval = '1 day';
      break;
    case '1Y':
      start.setFullYear(end.getFullYear() - 1);
      interval = 'weekly';
      break;
    case '10Y':
      start.setFullYear(end.getFullYear() - 10);
      interval = 'monthly';
      break;
    case '20Y':
      start.setFullYear(end.getFullYear() - 20);
      interval = 'monthly';
      break;
    default:
      start.setDate(end.getDate() - 1);
      interval = '5 minutes';
  }

  // IIFL API payload — matches docs exactly
  const payload = {
    exchange: exchange,           // e.g. "NSEEQ"
    instrumentId: instrumentId,   // string, e.g. "2885"
    interval: interval,           // e.g. "5 minutes", "1 day", "monthly"
    fromDate: fmtIIFLDate(start), // e.g. "19-Sep-2024"
    toDate: fmtIIFLDate(end)      // e.g. "20-Sep-2024"
  };

  const isIntraday = timeframe === '1D';

  const parseIIFLCandles = (raw) => {
    // Response: result[0].candles = [[timestamp, open, high, low, close, volume], ...]
    const candleArray = Array.isArray(raw?.result)
      ? (raw.result[0]?.candles || raw.result)
      : (Array.isArray(raw) ? raw : []);
    const out = [];
    for (const c of candleArray) {
      if (!Array.isArray(c) || c.length < 5) continue;
      const [t, o, h, l, cl] = c;
      if (!t || o == null || h == null || l == null || cl == null) continue;
      let dateObj;
      const ts = String(t);
      if (/^\d+$/.test(ts)) {
        const n = Number(ts);
        dateObj = new Date(n > 2000000000 ? n : n * 1000);
      } else {
        dateObj = new Date(ts.includes('T') ? ts : ts.replace(' ', 'T'));
      }
      if (isNaN(dateObj.getTime())) continue;
      const timeVal = isIntraday ? Math.floor(dateObj.getTime() / 1000) : dateObj.toISOString().split('T')[0];
      out.push({
        time: timeVal,
        open: +Number(o).toFixed(2),
        high: +Number(h).toFixed(2),
        low:  +Number(l).toFixed(2),
        close: +Number(cl).toFixed(2)
      });
    }
    return out;
  };

  // --- Fetch Yahoo Finance historical data ---
  try {
      const instKey = instrumentKey({ exchange, instrumentId });
      const liveQuote = session.quotes.find(q => instrumentKey(q) === instKey);
      const knownInst = knownInstruments.get(instKey);
      const symbolName = liveQuote?.symbol || knownInst?.symbol || '';
      
      if (!symbolName) throw new Error('Unknown symbol');

      // Strip exchange suffixes before building Yahoo ticker (e.g. "RELIANCE-EQ" -> "RELIANCE")
      const cleanSymbol = symbolName.replace(/-(EQ|BE|BZ|SM|ST|IL|IV|N1|N2|N3|N4|N5|N6|N7|N8)$/i, '').trim();
      const isNSE = exchange.startsWith('NSE') || exchange === 'NSEEQ';
      const isBSE = exchange.startsWith('BSE') || exchange === 'BSEEQ';
      const yahooSymbol = isNSE ? `${cleanSymbol}.NS` : isBSE ? `${cleanSymbol}.BO` : cleanSymbol;
      
      // Yahoo Finance chart API parameters
      let range, interval;
      switch(timeframe) {
        case '1D':  range = '1d';  interval = '5m';  break;
        case '1M':  range = '1mo'; interval = '1d';  break;
        case '1Y':  range = '1y';  interval = '1d';  break;
        case '10Y': range = '10y'; interval = '1mo'; break;
        case '20Y': range = 'max'; interval = '1mo'; break;
        default:    range = '1d';  interval = '5m';  break;
      }

      const yahooUrl = `https://query1.finance.yahoo.com/v8/finance/chart/${encodeURIComponent(yahooSymbol)}?range=${range}&interval=${interval}`;
      const yahooRes = await axios.get(yahooUrl, { timeout: 10000 });
      const chartResult = yahooRes.data?.chart?.result?.[0];
      
      if (!chartResult) throw new Error('Yahoo returned no chart data');

      const timestamps = chartResult.timestamp || [];
      const quote = chartResult.indicators?.quote?.[0] || {};
      const opens = quote.open || [];
      const highs = quote.high || [];
      const lows = quote.low || [];
      const closes = quote.close || [];
      const isIntraday = timeframe === '1D';

      let formatted = [];
      for (let i = 0; i < timestamps.length; i++) {
        const o = opens[i], h = highs[i], l = lows[i], c = closes[i];
        if (o == null || h == null || l == null || c == null) continue;
        
        const dateObj = new Date(timestamps[i] * 1000);
        const timeVal = isIntraday 
          ? timestamps[i]  // already unix seconds
          : dateObj.toISOString().split('T')[0];
        
        formatted.push({
          time: timeVal,
          open: +Number(o).toFixed(2),
          high: +Number(h).toFixed(2),
          low: +Number(l).toFixed(2),
          close: +Number(c).toFixed(2)
        });
      }

      // Deduplicate and sort
      const uniqueMap = new Map();
      formatted.forEach(item => uniqueMap.set(item.time, item));
      formatted = Array.from(uniqueMap.values()).sort((a, b) => a.time > b.time ? 1 : -1);

      if (formatted.length > 0) {
        console.log(`[CHART] Yahoo Finance fallback: ${formatted.length} candles for ${yahooSymbol} (${timeframe})`);
        return res.json({ success: true, source: 'yahoo', data: formatted });
      }
      throw new Error('No valid candles from Yahoo');
    } catch (yahooErr) {
      console.warn('[CHART] Yahoo Finance fallback also failed:', yahooErr.message);
      return res.json({ success: false, error: 'Chart data unavailable. Connect to IIFL or try again later.' });
    }
});

app.get('/api/auth/diag', async (req, res) => {
  const diag = {
    configured: configured(),
    appKey: CONFIG.appKey ? CONFIG.appKey.slice(0, 4) + '***' : 'MISSING',
    appSecretSet: Boolean(CONFIG.appSecret),
    redirectUri: CONFIG.redirectUri,
    apiBaseUrl: CONFIG.apiBaseUrl,
    marketsUrl: CONFIG.marketsUrl,
  };

  try {
    const testResp = await axios.post(`${CONFIG.apiBaseUrl}/getusersession`, 
      { clientId: 'DIAG_TEST', checkSum: 'DIAG_TEST' }, 
      {
        headers: {
          ...IIFL_HEADERS,
          'Content-Type': 'application/json',
          'AppKey': CONFIG.appKey || 'TEST',
        },
        timeout: 10000,
      }
    );
    diag.outboundTest = {
      status: testResp.status,
      data: testResp.data,
      note: 'IIFL API is reachable and responding.'
    };
  } catch (err) {
    diag.outboundTest = {
      status: err.response?.status || 'NO_RESPONSE',
      data: err.response?.data || err.message,
      note: err.response?.status === 403 ? 'Akamai or IIFL is blocking requests from this server IP.' : 'Error contacting IIFL API.'
    };
  }

  res.json(diag);
});

app.get('/auth/login', (req, res) => {
  browserSession(req, res);
  if (!configured()) return res.status(503).send('IIFL is not configured. Add IIFL_APP_KEY, IIFL_APP_SECRET, and IIFL_REDIRECT_URI to server/.env, then restart the server.');
  const authUrl = `${CONFIG.marketsUrl}/?v=1&appkey=${encodeURIComponent(CONFIG.appKey)}&redirecturl=${CONFIG.redirectUri}`;
  res.redirect(authUrl);
});

app.post('/api/auth/logout', (req, res) => {
  const session = browserSession(req, res);
  clearSession(session, 'Logged out by user.');
  res.json(publicSession(session));
});

app.get('/auth/callback', async (req, res) => {
  const session = browserSession(req, res);
  const code = req.query.code || req.query.authCode || req.query.authcode;
  if (!code || typeof code !== 'string') return res.status(400).send('IIFL did not provide an authorization code.');
  try {
    const clientId = callbackClientId(req);
    console.log(`[IIFL Auth] 🔑 Exchanging auth code for client: ${clientId}...`);
    await exchangeAuthorizationCode(code, clientId, session);
    await refreshLiveQuotes(session, { forceRest: true, watchlistOnly: true });
    console.log('[IIFL Auth] ✅ Authentication successful. Switched session to LIVE mode.');
    res.redirect('/');
  } catch (error) {
    clearSession(session, 'IIFL authentication failed.');
    const errorData = error.response?.data ? JSON.stringify(error.response.data) : 'No response body';
    console.error(`[IIFL auth] ❌ Token exchange failed (HTTP ${error.response?.status || error.message}):`, errorData);
    console.error(`[IIFL auth] Diagnostic context: redirectUri=${CONFIG.redirectUri}, appKey=${CONFIG.appKey ? CONFIG.appKey.slice(0, 4) + '***' : 'MISSING'}, clientId=${callbackClientId(req)}`);
    res.status(401).send(`IIFL authentication could not be completed (HTTP ${error.response?.status || 401}): ${errorData}. Check server/.env redirect URI and IIFL portal settings.`);
  }
});

app.get('*', sendTerminal);

// ---------------------------------------------------------------------------
// HTTP + WebSocket server startup
// ---------------------------------------------------------------------------
const server = http.createServer(app);

const wss = new WebSocketServer({ server, path: '/ws', perMessageDeflate: false });

wss.on('connection', (ws, req) => {
  const session = browserSessions.get(GLOBAL_SESSION_ID);

  ws.isAlive = true;
  try { ws._socket?.setNoDelay?.(true); } catch (_) {}

  session.wsClients.add(ws);
  console.log(`[WS] Client connected (${session.wsClients.size} client(s), mode: ${session.mode})`);

  // Send initial state immediately
  ws.send(JSON.stringify({
    type: 'init',
    sessionId: session.id,
    ...terminalPayload(session),
    indicesData: session.indicesData,
    timestamp: new Date().toISOString(),
    serverTimeMs: Date.now(),
  }));

  ws.on('pong', () => {
    ws.isAlive = true;
  });

  ws.on('message', (data) => {
    try {
      const msg = JSON.parse(data);
      if (msg.type === 'ping') {
        ws.isAlive = true;
        ws.send(JSON.stringify({ type: 'pong', timestamp: new Date().toISOString(), serverTimeMs: Date.now() }));
      } else if (msg.type === 'volume_view') {
        const nextActive = Boolean(msg.active);
        const nextPage = Math.max(0, Number(msg.page) || 0);
        const nextLimit = Math.max(1, Math.min(Number(msg.limit) || 50, 100));
        const nextQ = String(msg.q || '').slice(0, 32);
        ws.volumeView = { active: nextActive, page: nextPage, limit: nextLimit, q: nextQ };
        if (nextActive) {
          if (session.mode === 'LIVE' && session.accessToken && nseVolumeSeededAt === 0 && !nseVolumeSeedInFlight) {
            seedNseVolumeViaRest(session, false).catch(() => {});
          }
          try {
            ws.send(JSON.stringify({
              type: 'volume_update',
              ...getVolumeScannerPage(session, nextPage, nextLimit, nextQ),
            }));
          } catch (_) {}
        }
      }
    } catch (_) { /* ignore malformed messages */ }
  });

  ws.on('close', () => {
    session.wsClients.delete(ws);
    console.log(`[WS] Client disconnected (session ${session.id.slice(0, 8)}…, ${session.wsClients.size} remaining)`);
  });

  ws.on('error', () => {
    session.wsClients.delete(ws);
  });
});

// Clean up zombie/half-open WebSocket connections so dead buffers never stall live broadcasts
setInterval(() => {
  for (const [, session] of browserSessions) {
    for (const ws of session.wsClients) {
      if (ws.isAlive === false) {
        session.wsClients.delete(ws);
        try { ws.terminate(); } catch (_) {}
        continue;
      }
      ws.isAlive = false;
      try { ws.ping(); } catch (_) {}
    }
  }
}, 30000);

server.listen(CONFIG.port, CONFIG.host, async () => {
  console.log(`Trader Terminal running at http://${CONFIG.host}:${CONFIG.port}`);
  console.log(`WebSocket endpoint: ws://localhost:${CONFIG.port}/ws`);
  console.log(configured() ? 'IIFL credentials detected; awaiting daily browser login.' : 'Simulation mode; add server/.env to enable IIFL login.');

  // STEP 1: Dedicated Pre-Load of Core Equity Series (NSEEQ and BSEEQ)
  console.log('[IIFL Catalog] ⏳ Pre-loading NSE & BSE Equity contracts from IIFL...');
  try {
    const nseEqInstruments = await contractsFor('NSEEQ');
    if (nseEqInstruments.length > 0) {
      nseEqInstruments.forEach(inst => knownInstruments.set(instrumentKey(inst), inst));
    }
  } catch (err) {
    console.warn('[IIFL Catalog] ⚠️ NSEEQ preload notice:', err.message);
  }

  try {
    const bseEqInstruments = await contractsFor('BSEEQ');
    if (bseEqInstruments.length > 0) {
      bseEqInstruments.forEach(inst => knownInstruments.set(instrumentKey(inst), inst));
    }
  } catch (err) {
    console.warn('[IIFL Catalog] ⚠️ BSEEQ preload notice:', err.message);
  }

  syncCatalogWithNSEMaster();
  ensureSearchIndex();
  rebuildNseVolumeUniverse(browserSessions.get(GLOBAL_SESSION_ID));
  ensureVolumeBroadcastLoop();
  console.log(`[IIFL Catalog] ✅ Successfully pre-loaded contracts into memory (Total Catalog size: ${knownInstruments.size} instruments across NSE & BSE; NSE Volume Universe: ${nseVolumeRecords.length} scrips).`);

  // STEP 2: Safely launch background services only after Equity Catalog is ready
  console.log('[Services] 🚀 Starting background services (IIFL Stream, Quote Polling, NSE Scraper, Sensex Resolver)...');
  const globalSession = browserSessions.get(GLOBAL_SESSION_ID);
  if (globalSession) {
    advanceSimulation(globalSession);
    if (globalSession.accessToken) {
      console.log('[IIFL STREAM] 🔌 Restoring IIFL Stream on server startup...');
      globalSession.quotes = globalSession.watchlist.map((inst, idx) => makeEmptyLiveQuote(inst, idx));
      rebuildQuoteIndex(globalSession);
      resetNseVolumeUniverseForLive();
      ensureIIFLStream(globalSession);
      refreshLiveQuotes(globalSession, { forceRest: true, watchlistOnly: true }).catch(() => {});
      setTimeout(() => {
        if (globalSession.mode === 'LIVE' && globalSession.accessToken) {
          seedNseVolumeViaRest(globalSession).catch(() => {});
        }
      }, 4000);
    }
  }
  startPolling();
  nseScraper.startNSEScraper(5 * 60 * 1000);
  nse52WMaster.startDaily52WSchedule();
  fetchSensexToken();
  setInterval(fetchSensexToken, 24 * 60 * 60 * 1000);
});

