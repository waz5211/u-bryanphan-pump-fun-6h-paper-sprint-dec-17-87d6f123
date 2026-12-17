// Feather Sprint: a selective graduation-track bot for the pump.fun
// bonding-curve replay.
//
// Most new curves die near their starting price, and trading them often
// just bleeds the ~1.25% curve fee on each side. The coins with a real
// chance are the ones that attract tens of SOL of real reserve within
// their first few hundred slots: that much early money means broad demand,
// and those curves are the ones that can run toward graduation. This bot
// buys a small, fixed slice only when a young curve first reaches that
// reserve band with buy-dominated flow from many distinct wallets, then
// rides it with a wide trailing stop, a hard stop, a distant take-profit
// and time/stale stops. It never adds to a position and never re-enters a
// coin, so turnover (and fees) stay low.
//
// A pacing rule keeps the guardrail of 20 distinct round-tripped coins in
// reach: if distinct coins bought lag far behind elapsed slots, entry
// thresholds relax and size shrinks until the pace recovers.
//
// Everything is deterministic: decisions depend only on the event stream.

import { runBot } from './vendor/makefun-bot.ts';
import type { Batch, BotState, OrderInput } from './vendor/makefun-bot.ts';

const LAMPORTS = 1_000_000_000;
// Price of a fresh curve: 30 SOL virtual quote over 1.073e15 virtual tokens.
const INITIAL_PRICE = 30_000_000_000 / 1_073_000_000_000_000;

// Entry thresholds (strong signal).
const MIN_REAL_SOL = 35;
const MAX_REAL_SOL = 48;
const MAX_AGE_SLOTS = 400;
const MOM_SHORT_SLOTS = 80;
const MIN_BUY_SHARE = 0.5;
const MIN_UNIQUE_BUYERS = 8;
const MIN_RECENT_TRADES = 12;
const MIN_MULTIPLE = 1.0;
const MAX_MULTIPLE = 6.5;

// Exit thresholds.
const TAKE_PROFIT = 1.2;
const TRAIL_ARM = 0.3;
const TRAIL_DROP = 0.22;
const HARD_STOP = -0.18;
const TIME_STOP_SLOTS = 1800;
const STALE_SLOTS = 600;
const STALE_GAIN = 0.05;
const MAX_HOLD_MULTIPLE = 12.5;

// Sizing.
const MAX_ORDER_SOL = 0.06;
const MIN_ORDER_SOL = 0.02;
const MAX_ENTRIES_PER_MINT = 1;

interface PricePoint {
  slot: number;
  price: number;
}

interface FlowPoint {
  slot: number;
  isBuy: boolean;
  user: string;
  sol: number;
}

interface Track {
  mint: string;
  firstSlot: number;
  history: PricePoint[];
  flow: FlowPoint[];
  lastPrice: number;
  entries: number;
  cooldownUntil: number;
  entryPrice: number;
  entrySlot: number;
  peakPrice: number;
  relaxed: boolean;
}

const tracks = new Map<string, Track>();
const boughtMints = new Set<string>();
let firstSlotSeen = -1;

function trackFor(mint: string, slot: number): Track {
  let t = tracks.get(mint);
  if (t === undefined) {
    t = {
      mint,
      firstSlot: slot,
      history: [],
      flow: [],
      lastPrice: 0,
      entries: 0,
      cooldownUntil: 0,
      entryPrice: 0,
      entrySlot: -1,
      peakPrice: 0,
      relaxed: false,
    };
    tracks.set(mint, t);
  }
  return t;
}

function priceAt(t: Track, slot: number): number {
  // Latest recorded price at or before `slot`; 0 when history starts later.
  let lo = 0;
  let hi = t.history.length - 1;
  let found = 0;
  while (lo <= hi) {
    const mid = (lo + hi) >> 1;
    if (t.history[mid].slot <= slot) {
      found = t.history[mid].price;
      lo = mid + 1;
    } else {
      hi = mid - 1;
    }
  }
  return found;
}

interface FlowStats {
  trades: number;
  buyShare: number;
  uniqueBuyers: number;
  buySol: number;
  sellSol: number;
}

function flowStats(t: Track, slot: number, windowSlots: number): FlowStats {
  let buys = 0;
  let sells = 0;
  let buySol = 0;
  let sellSol = 0;
  const buyers = new Set<string>();
  for (let i = t.flow.length - 1; i >= 0; i--) {
    const f = t.flow[i];
    if (f.slot < slot - windowSlots) break;
    if (f.isBuy) {
      buys++;
      buySol += f.sol;
      buyers.add(f.user);
    } else {
      sells++;
      sellSol += f.sol;
    }
  }
  const trades = buys + sells;
  return {
    trades,
    buyShare: trades === 0 ? 0 : buys / trades,
    uniqueBuyers: buyers.size,
    buySol,
    sellSol,
  };
}

function ingest(batch: Batch): Set<string> {
  const touched = new Set<string>();
  for (const fill of batch.fills) {
    const t = trackFor(fill.mint, batch.slot);
    if (fill.status === 'filled' && fill.side === 'buy') {
      const tokens = Number(fill.token_amount);
      if (tokens > 0) {
        const paid = Number(fill.quote_lamports) / tokens;
        if (t.entrySlot < 0 || t.entryPrice === 0) {
          t.entryPrice = paid;
          t.entrySlot = fill.slot;
          t.peakPrice = Math.max(t.lastPrice, paid);
        } else {
          // Blend the average cost when adding to a position.
          t.entryPrice = (t.entryPrice + paid) / 2;
        }
      }
      boughtMints.add(fill.mint);
    }
    if (fill.status === 'filled' && fill.side === 'sell') {
      const gain = t.entryPrice > 0 && t.lastPrice > 0 ? t.lastPrice / t.entryPrice - 1 : 0;
      t.cooldownUntil = batch.slot + (gain > 0 ? 600 : 1800);
      t.entryPrice = 0;
      t.entrySlot = -1;
      t.peakPrice = 0;
      t.relaxed = false;
    }
  }
  for (const e of batch.events) {
    if (e.event === 'CreateEvent') {
      const t = trackFor(e.mint, e.slot);
      t.lastPrice = INITIAL_PRICE;
      t.history.push({ slot: e.slot, price: INITIAL_PRICE });
    } else if (e.event === 'TradeEvent') {
      const t = trackFor(e.mint, e.slot);
      const price = Number(e.virtual_quote_reserves) / Number(e.virtual_token_reserves);
      t.lastPrice = price;
      const last = t.history[t.history.length - 1];
      if (last === undefined || e.slot - last.slot >= 4 || Math.abs(price / last.price - 1) > 0.03) {
        t.history.push({ slot: e.slot, price });
      }
      t.flow.push({
        slot: e.slot,
        isBuy: e.is_buy,
        user: e.user,
        sol: Number(e.quote_amount) / LAMPORTS,
      });
      touched.add(e.mint);
      // Prune old points occasionally so long-lived curves stay cheap.
      if (t.history.length > 900) {
        const cutoff = e.slot - 2400;
        let drop = 0;
        while (drop < t.history.length && t.history[drop].slot < cutoff) drop++;
        if (drop > 0) t.history.splice(0, drop);
      }
      if (t.flow.length > 1200) {
        const cutoff = e.slot - 1200;
        let drop = 0;
        while (drop < t.flow.length && t.flow[drop].slot < cutoff) drop++;
        if (drop > 0) t.flow.splice(0, drop);
      }
    }
  }
  return touched;
}

function pendingMints(state: BotState): Set<string> {
  const out = new Set<string>();
  for (const p of state.pending.values()) out.add(p.order.mint);
  return out;
}

function shouldExit(t: Track, slot: number, realSol: number): boolean {
  if (t.entryPrice <= 0 || t.lastPrice <= 0) return false;
  const gain = t.lastPrice / t.entryPrice - 1;
  const peakGain = t.peakPrice / t.entryPrice - 1;
  const age = slot - t.entrySlot;
  if (gain >= TAKE_PROFIT) return true;
  if (peakGain >= TRAIL_ARM && t.lastPrice <= t.peakPrice * (1 - TRAIL_DROP)) return true;
  if (gain <= HARD_STOP) return true;
  if (t.lastPrice / INITIAL_PRICE >= MAX_HOLD_MULTIPLE) return true;
  if (realSol < 0.8) return true;
  if (age >= TIME_STOP_SLOTS) return true;
  if (age >= STALE_SLOTS && gain < STALE_GAIN) return true;
  if (t.relaxed && age >= 350 && gain < 0.03) return true;
  return false;
}

interface Candidate {
  mint: string;
  score: number;
  sizeSol: number;
  relaxed: boolean;
}

function evaluate(
  state: BotState,
  t: Track,
  slot: number,
  relaxedMode: boolean,
): Candidate | null {
  const curve = state.curves.get(t.mint);
  if (curve === undefined || curve.complete) return null;
  const realSol = Number(curve.real_quote_reserves) / LAMPORTS;
  if (realSol < (relaxedMode ? 5 : MIN_REAL_SOL) || realSol > (relaxedMode ? 60 : MAX_REAL_SOL)) return null;
  if (t.lastPrice <= 0) return null;
  const multiple = t.lastPrice / INITIAL_PRICE;
  if (multiple < MIN_MULTIPLE || multiple > (relaxedMode ? 6 : MAX_MULTIPLE)) return null;
  if (slot < t.cooldownUntil || t.entries >= MAX_ENTRIES_PER_MINT) return null;

  // The signal is speed: real money arriving within the first slots of a
  // curve's life. Waiting for a long momentum window buys after the move.
  const createdSlot = curve.created_slot ?? t.firstSlot;
  const age = slot - createdSlot;
  if (!relaxedMode && age > MAX_AGE_SLOTS) return null;
  if (relaxedMode && age > 600) return null;
  const pastShort = priceAt(t, slot - MOM_SHORT_SLOTS);
  const momShort = pastShort > 0 ? t.lastPrice / pastShort - 1 : 0;
  const momLong = multiple - 1;

  const flow = flowStats(t, slot, 400);
  if (flow.trades < MIN_RECENT_TRADES) return null;
  if (flow.buyShare < MIN_BUY_SHARE) return null;
  if (flow.uniqueBuyers < MIN_UNIQUE_BUYERS) return null;

  const capSol = Number(state.maxBuyLamports(t.mint)) / LAMPORTS;
  let sizeSol = Math.min(capSol * 0.95, MAX_ORDER_SOL);
  if (relaxedMode) sizeSol = Math.min(sizeSol, 0.02);
  if (sizeSol < (relaxedMode ? 0.012 : MIN_ORDER_SOL)) return null;

  const score =
    momLong * 2 + momShort * 3 + flow.buyShare + Math.min(flow.uniqueBuyers, 40) / 40 +
    Math.min(realSol, 60) / 60;
  return { mint: t.mint, score, sizeSol, relaxed: relaxedMode };
}

await runBot({
  onBatch(state: BotState, batch: Batch): OrderInput[] {
    if (firstSlotSeen < 0) firstSlotSeen = batch.slot;
    const touched = ingest(batch);
    const orders: OrderInput[] = [];
    const pending = pendingMints(state);

    // Keep peaks current for held positions.
    for (const mint of state.positions.keys()) {
      const t = tracks.get(mint);
      if (t !== undefined && t.lastPrice > t.peakPrice) t.peakPrice = t.lastPrice;
    }

    // Exits first: freeing a slot matters more than a new entry.
    for (const [mint, holding] of state.positions) {
      if (pending.has(mint)) continue;
      const t = tracks.get(mint);
      const curve = state.curves.get(mint);
      if (t === undefined || curve === undefined || curve.complete) continue;
      const realSol = Number(curve.real_quote_reserves) / LAMPORTS;
      if (holding.token_amount > 0n) {
        t.entryPrice = Number(holding.cost_lamports) / Number(holding.token_amount);
      }
      if (shouldExit(t, batch.slot, realSol)) {
        orders.push({
          side: 'sell',
          mint,
          token_amount: holding.token_amount,
          max_slippage_bps: 9500,
        });
        pending.add(mint);
      }
    }

    const elapsed = batch.slot - firstSlotSeen;
    const behindPace = boughtMints.size < 22 && elapsed > 20000 &&
      elapsed / (boughtMints.size + 1) > 3000;

    // Fresh entries share the remaining order budget.
    let committed = state.committedPositionCount();
    const freeCashSol = Number(state.freeCashLamports()) / LAMPORTS;
    let spentSol = 0;

    const candidates: Candidate[] = [];
    for (const mint of touched) {
      if (pending.has(mint) || state.positions.has(mint)) continue;
      const t = tracks.get(mint);
      if (t === undefined) continue;
      const strong = evaluate(state, t, batch.slot, false);
      if (strong !== null) {
        candidates.push(strong);
      } else if (behindPace) {
        const relaxed = evaluate(state, t, batch.slot, true);
        if (relaxed !== null) candidates.push(relaxed);
      }
    }
    candidates.sort((a, b) => b.score - a.score);

    for (const c of candidates) {
      if (orders.length >= 14) break;
      if (committed >= state.hello.caps.max_open_positions) break;
      if (spentSol + c.sizeSol > freeCashSol - 0.05) continue;
      const t = trackFor(c.mint, batch.slot);
      orders.push({
        side: 'buy',
        mint: c.mint,
        quote_lamports: BigInt(Math.floor(c.sizeSol * LAMPORTS)),
        max_slippage_bps: 700,
      });
      t.entries++;
      t.relaxed = c.relaxed;
      t.entrySlot = batch.slot;
      t.entryPrice = t.lastPrice;
      t.peakPrice = t.lastPrice;
      committed++;
      spentSol += c.sizeSol;
    }

    return orders;
  },
});
