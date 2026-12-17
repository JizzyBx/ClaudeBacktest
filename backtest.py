"""
Funding Rate Arbitrage Backtest
================================
Strategy: Delta-neutral funding farming.
  - Long spot (proxy: treat perp mark price as spot, since spot/perp basis
    is near-zero for liquid pairs and we don't hold directional risk)
  - Short perp
  - Collect funding payments every 8h funding interval when rate is positive
  - Enter when annualized funding rate clears ENTRY_APR threshold
  - Exit when annualized funding rate drops below EXIT_APR threshold OR flips negative
  - Hysteresis band (ENTRY_APR > EXIT_APR) prevents flip-flopping on noise

No price-direction signal. No TP/SL/MAX_BARS. Position is market-neutral:
PnL = funding payments collected - fees (open/close both legs) - any
small residual spot/perp basis slippage approximated via SLIP.

stdlib only. Follows HANDOFF_Backtest_Pipeline.md sharding/merge conventions.
"""

import csv
import io
import json
import sys
import time
import urllib.request
import urllib.error
import zipfile
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone

# ───────────────────────── Config ─────────────────────────

# Top 30 liquid USDT-M perpetuals on Binance Futures (stable large-cap/major
# list; not re-derived from a live volume snapshot — majors have held top-30
# liquidity ranking consistently). 1000-prefix coins used as-is per pipeline notes.
ALL_SYMBOLS = [
    "BTCUSDT", "ETHUSDT", "BNBUSDT", "SOLUSDT", "XRPUSDT",
    "DOGEUSDT", "ADAUSDT", "AVAXUSDT", "LINKUSDT", "TONUSDT",
    "DOTUSDT", "TRXUSDT", "MATICUSDT", "LTCUSDT", "BCHUSDT",
    "NEARUSDT", "UNIUSDT", "APTUSDT", "ICPUSDT", "ETCUSDT",
    "FILUSDT", "ATOMUSDT", "HBARUSDT", "SUIUSDT", "ARBUSDT",
    "OPUSDT", "INJUSDT", "RNDRUSDT", "1000PEPEUSDT", "1000SHIBUSDT",
]

NUM_SHARDS = 8
WORKERS = 16

# 2 full years back from Dec 2026
START_YM = (2024, 12)
END_YM = (2026, 11)

# Capital & execution assumptions (confirmed: $10k, 1x / realistic arb)
CAPITAL = 10_000.0
LEVERAGE = 1.0
FEE = 0.0004       # 4 bps taker, applied per leg per side (open+close)
SLIP = 0.0002      # 2 bps residual spot/perp basis slippage per leg

# Position sizing: how much notional (per leg) to deploy on a single
# concurrent opportunity. Not risk/SL-based like directional strategies --
# capped by capital and leverage, split across however many symbols are
# eligible at once (see ALLOC_FRACTION).
ALLOC_FRACTION = 0.10   # deploy up to 10% of capital per open position
MAX_CONCURRENT = 10     # cap simultaneous open arb positions

# Entry/exit now PERCENTILE-based rather than fixed APR thresholds.
# Why: fixed 20%/2% APR thresholds meant the strategy only fired during
# the Dec'24-Feb'25 bull-market funding spike (BTC funding hit multi-month
# highs / 100%+ annualized during that window per contemporaneous reporting)
# and sat mostly idle/losing the other ~21 months, since normal-regime
# funding rarely reaches 20% APR at all. A fixed threshold calibrated to
# one regime doesn't generalize to others.
#
# Percentile rule: enter a symbol when its OWN current funding rate is in
# the top ROLLING_PERCENTILE_WINDOW-interval lookback's ENTRY_PERCENTILE,
# exit when it drops out of EXIT_PERCENTILE. This adapts per-symbol and
# per-regime instead of assuming "20% APR" means the same thing in every
# market condition.
#
# BUG FOUND + FIXED (prior version): a 90th-percentile gate over a SHORT
# (180-interval / 60-day) window is not actually selective -- by
# construction it still fires ~10% of all intervals, forever, in any
# regime, because the window re-normalizes around whatever just happened.
# Once any short elevated streak begins, the window itself becomes
# "elevated," so the next slightly-elevated reading still clears 90th
# percentile against it. Result in practice: entries every 8-48h, 3,293
# trades over 2 years, ~2.5% WR, paying the ~$2.40 round-trip cost almost
# every cycle (see backtest_report analysis). This is a self-reinforcing
# churn loop, not a working filter.
#
# Fix: window widened well beyond any realistic holding period (365 days,
# not 60) so it reflects genuine long-run "normal" conditions rather than
# re-normalizing around recent trades, and the entry bar raised to 97th
# percentile so it's selecting true outliers, not "top decile of a window
# that updates every cycle." A percentile gate can never be made fully
# immune to this (it is definitionally "top X% of the window, however wide"),
# so MIN_ABSOLUTE_ENTRY_APR below is the real backstop: percentile decides
# WHICH symbol/moment is relatively attractive, the absolute floor decides
# whether it's worth paying costs for at all.
ROLLING_PERCENTILE_WINDOW = 1095   # ~365 days of 8h intervals, trailing lookback
ENTRY_PERCENTILE = 97.0            # enter when current rate >= 97th pct of trailing window
EXIT_PERCENTILE = 70.0             # exit when current rate drops below 70th pct of trailing window
MIN_PERCENTILE_HISTORY = 270       # ~90 days -- need real history before percentile means anything

# Fixed APR floor -- the REAL backstop against the percentile-churn problem
# above, since a percentile gate alone can never stop firing periodically by
# construction. This must be high enough that clearing it, by itself, means
# something (not just "slightly above a noisy recent window"). Raised from
# 5% (too low -- basically never binding, let the percentile-reentry bug run
# unchecked) to 15%, closer to the original fixed-threshold version's entry
# bar, which at least proved there IS enough edge above that level to be
# worth testing (see backtest_report_fa729e.json's aggregate numbers, even
# though that run's edge turned out to be regime-concentrated).
MIN_ABSOLUTE_ENTRY_APR = 15.0

# Exit floor: don't hold through funding dropping all the way to near-zero
# just because it's still "70th percentile of a quiet year." Mirrors the
# ENTRY floor's role on the exit side.
MIN_ABSOLUTE_EXIT_APR = 3.0

MIN_INTERVALS = 6   # need at least this many funding intervals of data to bother

# Anti-churn controls: round-trip fee+slip cost (~$2.40 on $1k notional at
# default FEE/SLIP) was eating positions that exited after 1-2 intervals
# before funding had time to cover the cost. Backtest showed trades holding
# <=2 intervals averaged -$2.37 (pure cost), while trades holding >10
# intervals averaged +$5.32. These two controls stop the single-interval
# flip-flop without touching the core entry/exit logic.
MIN_HOLD_INTERVALS = 6     # don't even check exit condition before this many intervals held (~48h)
EXIT_CONFIRM_INTERVALS = 2  # exit condition must hold for this many consecutive intervals before closing

FUNDING_INTERVALS_PER_YEAR = 365 * 3  # 8h funding, 3x/day

BINANCE_KLINES_BASE = "https://data.binance.vision/data/futures/um/monthly/klines"
# Funding rate also lives on the static (non-geo-blocked) archive, unlike
# fapi.binance.com/fapi/v1/fundingRate which returns HTTP 451 from US-hosted
# IPs (GitHub Actions runners included). No interval component -- funding
# isn't a candle. Monthly-only (no daily variant published).
BINANCE_FUNDING_BASE = "https://data.binance.vision/data/futures/um/monthly/fundingRate"


# ───────────────────────── Data fetch ─────────────────────────

def _year_months(start_ym, end_ym):
    y, m = start_ym
    out = []
    while (y, m) <= end_ym:
        out.append((y, m))
        m += 1
        if m > 12:
            m = 1
            y += 1
    return out


def fetch_funding_month(symbol, year, month):
    """Fetch one month of funding-rate history from the static archive.
    Returns list of (funding_time_ms, funding_rate_float).
    CSV header varies across Binance's own archive vintages (seen both
    'fundingTime,fundingRate' and 'calc_time,...,last_funding_rate'), so
    columns are located by name, not position."""
    ym = f"{year:04d}-{month:02d}"
    url = f"{BINANCE_FUNDING_BASE}/{symbol}/{symbol}-fundingRate-{ym}.zip"
    try:
        req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
        with urllib.request.urlopen(req, timeout=20) as resp:
            blob = resp.read()
    except urllib.error.HTTPError as e:
        if e.code == 404:
            return []
        return []
    except Exception:
        return []

    out = []
    try:
        with zipfile.ZipFile(io.BytesIO(blob)) as zf:
            name = zf.namelist()[0]
            with zf.open(name) as f:
                text = io.TextIOWrapper(f, encoding="utf-8")
                reader = csv.reader(text)
                header = next(reader, None)
                if not header:
                    return []
                header_lc = [h.strip().lower() for h in header]
                time_idx = None
                rate_idx = None
                for i, h in enumerate(header_lc):
                    if h in ("fundingtime", "calc_time", "funding_time"):
                        time_idx = i
                    if h in ("fundingrate", "last_funding_rate", "funding_rate"):
                        rate_idx = i
                if time_idx is None or rate_idx is None:
                    return []
                for row in reader:
                    if not row or len(row) <= max(time_idx, rate_idx):
                        continue
                    try:
                        ts = int(float(row[time_idx]))
                        if ts > 10**14:
                            ts = ts // 1000
                        fr = float(row[rate_idx])
                    except (ValueError, IndexError):
                        continue
                    out.append((ts, fr))
    except Exception:
        return []
    return out


def fetch_symbol_funding(symbol):
    """Fetch full funding history for the backtest window via monthly archives."""
    months = _year_months(START_YM, END_YM)
    rows = []
    for (y, m) in months:
        rows.extend(fetch_funding_month(symbol, y, m))
    rows.sort(key=lambda r: r[0])
    # dedupe by timestamp
    seen = set()
    deduped = []
    for ts, fr in rows:
        if ts in seen:
            continue
        seen.add(ts)
        deduped.append((ts, fr))
    return deduped


def fetch_kline_month(symbol, year, month):
    """Fetch one month of 8h klines (used only for mark price reference /
    sanity, not for a directional signal). Returns list of (ts, close)."""
    ym = f"{year:04d}-{month:02d}"
    url = f"{BINANCE_KLINES_BASE}/{symbol}/8h/{symbol}-8h-{ym}.zip"
    try:
        req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
        with urllib.request.urlopen(req, timeout=20) as resp:
            blob = resp.read()
    except urllib.error.HTTPError as e:
        if e.code == 404:
            return []
        return []
    except Exception:
        return []

    out = []
    try:
        with zipfile.ZipFile(io.BytesIO(blob)) as zf:
            name = zf.namelist()[0]
            with zf.open(name) as f:
                text = io.TextIOWrapper(f, encoding="utf-8")
                reader = csv.reader(text)
                for row in reader:
                    if not row or not row[0].isdigit():
                        continue
                    ts = int(row[0])
                    if ts > 10**14:
                        ts = ts // 1000
                    close = float(row[4])
                    out.append((ts, close))
    except Exception:
        return []
    return out


def fetch_symbol_marks(symbol):
    months = _year_months(START_YM, END_YM)
    rows = []
    for (y, m) in months:
        rows.extend(fetch_kline_month(symbol, y, m))
    rows.sort(key=lambda r: r[0])
    seen = set()
    deduped = []
    for ts, c in rows:
        if ts in seen:
            continue
        seen.add(ts)
        deduped.append((ts, c))
    return deduped


# ───────────────────────── Backtest core ─────────────────────────

def _percentile_rank(window_values, current_value):
    """What percentile does current_value fall at, relative to window_values
    (a trailing history, current value typically included as the last entry)?
    0-100 scale. Pure stdlib, no numpy."""
    if not window_values:
        return 50.0
    n = len(window_values)
    le_count = sum(1 for v in window_values if v <= current_value)
    return 100.0 * le_count / n


def backtest_symbol(symbol, funding_rows, mark_rows):
    """
    funding_rows: list of (ts_ms, rate) sorted ascending, one per 8h interval
    mark_rows: list of (ts_ms, close) for approximate entry/exit pricing

    Strategy: iterate funding intervals in order. Track whether we're
    "in position" for this symbol. Entry/exit are PERCENTILE-based against
    this symbol's own trailing ROLLING_PERCENTILE_WINDOW history -- adapts
    to whatever regime is currently in effect instead of assuming a fixed
    APR number means the same thing in a bull-funding spike vs a quiet
    market (see config comments). An absolute floor (MIN_ABSOLUTE_ENTRY_APR)
    still guards against entering on a "high percentile" reading that's
    only high relative to an abnormally low/negative regime.

    Each interval held while in-position banks the funding payment (if
    positive) as PnL directly (we are short perp, so we RECEIVE positive
    funding). Anti-churn controls (MIN_HOLD_INTERVALS, EXIT_CONFIRM_INTERVALS)
    unchanged from the fixed-threshold version.
    """
    trades = []
    if len(funding_rows) < MIN_INTERVALS or not mark_rows:
        return trades

    # build a simple lookup: nearest mark price <= ts
    mark_ts = [r[0] for r in mark_rows]
    mark_px = [r[1] for r in mark_rows]

    def price_at(ts):
        # binary search for nearest preceding mark
        lo, hi = 0, len(mark_ts) - 1
        if ts <= mark_ts[0]:
            return mark_px[0]
        if ts >= mark_ts[-1]:
            return mark_px[-1]
        while lo < hi:
            mid = (lo + hi + 1) // 2
            if mark_ts[mid] <= ts:
                lo = mid
            else:
                hi = mid - 1
        return mark_px[lo]

    in_position = False
    entry_ts = None
    entry_px = None
    accumulated_funding_pnl = 0.0
    intervals_held = 0
    exit_streak = 0  # consecutive intervals the exit condition has held
    last_exit_reason = None
    notional = CAPITAL * ALLOC_FRACTION * LEVERAGE

    rates_only = [r for (_, r) in funding_rows]

    for idx, (ts, rate) in enumerate(funding_rows):
        apr = rate * FUNDING_INTERVALS_PER_YEAR * 100.0  # as %

        # trailing window strictly BEFORE this interval (no lookahead) --
        # use up to ROLLING_PERCENTILE_WINDOW prior intervals, current rate
        # ranked against that history
        window_start = max(0, idx - ROLLING_PERCENTILE_WINDOW)
        trailing = rates_only[window_start:idx]
        have_enough_history = len(trailing) >= MIN_PERCENTILE_HISTORY
        pct_rank = _percentile_rank(trailing, rate) if have_enough_history else None

        if not in_position:
            entry_signal = (
                have_enough_history
                and pct_rank is not None
                and pct_rank >= ENTRY_PERCENTILE
                and apr >= MIN_ABSOLUTE_ENTRY_APR
            )
            if entry_signal:
                in_position = True
                entry_ts = ts
                entry_px = price_at(ts)
                accumulated_funding_pnl = 0.0
                intervals_held = 0
                exit_streak = 0
                last_exit_reason = None
                # open cost: fee+slip on both legs (spot buy + perp short)
                open_cost = notional * (FEE + SLIP) * 2
                accumulated_funding_pnl -= open_cost
        else:
            # we are short perp -> positive funding rate means shorts receive
            funding_pnl = notional * rate
            accumulated_funding_pnl += funding_pnl
            intervals_held += 1

            exit_condition = (
                rate < 0
                or apr < MIN_ABSOLUTE_EXIT_APR
                or (have_enough_history and pct_rank is not None and pct_rank < EXIT_PERCENTILE)
            )
            if exit_condition:
                exit_streak += 1
                if rate < 0:
                    last_exit_reason = 'funding_flipped_negative'
                elif apr < MIN_ABSOLUTE_EXIT_APR:
                    last_exit_reason = 'apr_below_absolute_floor'
                else:
                    last_exit_reason = 'pct_below_exit'
            else:
                exit_streak = 0
                last_exit_reason = None

            should_exit = (
                intervals_held >= MIN_HOLD_INTERVALS
                and exit_streak >= EXIT_CONFIRM_INTERVALS
            )
            if should_exit:
                exit_px = price_at(ts)
                close_cost = notional * (FEE + SLIP) * 2
                accumulated_funding_pnl -= close_cost
                trades.append({
                    'symbol': symbol,
                    'side': 'funding_short',
                    'entry_ts': entry_ts,
                    'exit_ts': ts,
                    'entry_price': entry_px,
                    'exit_price': exit_px,
                    'pnl': accumulated_funding_pnl,
                    'reason': last_exit_reason,
                    'bars': intervals_held,
                })
                in_position = False

    # close any open position at end of data
    if in_position:
        exit_px = price_at(funding_rows[-1][0])
        close_cost = notional * (FEE + SLIP) * 2
        accumulated_funding_pnl -= close_cost
        trades.append({
            'symbol': symbol,
            'side': 'funding_short',
            'entry_ts': entry_ts,
            'exit_ts': funding_rows[-1][0],
            'entry_price': entry_px,
            'exit_price': exit_px,
            'pnl': accumulated_funding_pnl,
            'reason': 'end_of_data',
            'bars': intervals_held,
        })

    return trades


# ───────────────────────── Stats ─────────────────────────

def _pf_wr(trade_subset):
    """profit_factor and win_rate for an arbitrary subset of trades."""
    if not trade_subset:
        return 0.0, 0.0
    wins = [t for t in trade_subset if t['pnl'] > 0]
    losses = [t for t in trade_subset if t['pnl'] <= 0]
    win_rate = 100.0 * len(wins) / len(trade_subset)
    gross_win = sum(t['pnl'] for t in wins)
    gross_loss = abs(sum(t['pnl'] for t in losses))
    pf = (gross_win / gross_loss) if gross_loss > 0 else (float('inf') if gross_win > 0 else 0.0)
    return pf, win_rate


def stats(trades):
    if not trades:
        return {
            'total': 0, 'win_rate': 0.0, 'profit_factor': 0.0, 'net_pnl': 0.0,
            'max_drawdown': 0.0, 'avg_win': 0.0, 'avg_loss': 0.0, 'expectancy': 0.0,
            'longs': 0, 'shorts': 0, 'monthly': {}, 'per_coin': {},
            'quarterly': {}, 'best_quarter_excluded_pf': 0.0,
            'best_quarter_excluded_net_pnl': 0.0, 'best_quarter': None,
        }

    total = len(trades)
    wins = [t for t in trades if t['pnl'] > 0]
    losses = [t for t in trades if t['pnl'] <= 0]
    win_rate = 100.0 * len(wins) / total if total else 0.0
    gross_win = sum(t['pnl'] for t in wins)
    gross_loss = abs(sum(t['pnl'] for t in losses))
    profit_factor = (gross_win / gross_loss) if gross_loss > 0 else (float('inf') if gross_win > 0 else 0.0)
    net_pnl = sum(t['pnl'] for t in trades)
    avg_win = (gross_win / len(wins)) if wins else 0.0
    avg_loss = (-gross_loss / len(losses)) if losses else 0.0
    expectancy = net_pnl / total if total else 0.0

    # max drawdown over equity curve sorted by exit_ts
    ordered = sorted(trades, key=lambda t: t['exit_ts'])
    equity = 0.0
    peak = 0.0
    max_dd = 0.0
    for t in ordered:
        equity += t['pnl']
        peak = max(peak, equity)
        dd = peak - equity
        max_dd = max(max_dd, dd)

    monthly = {}
    for t in ordered:
        ym = datetime.fromtimestamp(t['exit_ts'] / 1000, tz=timezone.utc).strftime('%Y-%m')
        d = monthly.setdefault(ym, {'pnl': 0.0, 'n': 0, 'w': 0})
        d['pnl'] += t['pnl']
        d['n'] += 1
        if t['pnl'] > 0:
            d['w'] += 1

    # REGIME-SPLIT REPORTING: a strategy that made all its money in one hot
    # quarter and was flat/negative every other quarter is NOT the same thing
    # as a strategy with steady edge, even if aggregate PF looks great. This
    # directly targets the failure mode seen in the fixed-APR version: ~100%
    # of net PnL came from Dec'24-Feb'25 (a historically extreme bull-market
    # funding spike), with the remaining ~21 months at PF 0.96 (a loser).
    def quarter_key(ts_ms):
        dt = datetime.fromtimestamp(ts_ms / 1000, tz=timezone.utc)
        q = (dt.month - 1) // 3 + 1
        return f"{dt.year}-Q{q}"

    quarterly = {}
    for t in ordered:
        qk = quarter_key(t['exit_ts'])
        d = quarterly.setdefault(qk, {'pnl': 0.0, 'n': 0, 'w': 0, 'pf': 0.0, 'wr': 0.0})
        d['pnl'] += t['pnl']
        d['n'] += 1
        if t['pnl'] > 0:
            d['w'] += 1
    for qk, d in quarterly.items():
        q_trades = [t for t in ordered if quarter_key(t['exit_ts']) == qk]
        d['pf'], d['wr'] = _pf_wr(q_trades)

    # identify the single best quarter by net pnl, then recompute PF/WR with
    # every trade from that quarter removed -- this is the honest "take away
    # your best quarter, what's left?" check
    best_quarter_excluded_pf = profit_factor
    best_quarter_excluded_net_pnl = net_pnl
    best_quarter = None
    if quarterly:
        best_quarter = max(quarterly.items(), key=lambda kv: kv[1]['pnl'])[0]
        remainder = [t for t in ordered if quarter_key(t['exit_ts']) != best_quarter]
        best_quarter_excluded_pf, _ = _pf_wr(remainder)
        best_quarter_excluded_net_pnl = sum(t['pnl'] for t in remainder)

    per_coin = {}
    for t in trades:
        d = per_coin.setdefault(t['symbol'], {'pnl': 0.0, 'n': 0, 'w': 0, 'wr': 0.0})
        d['pnl'] += t['pnl']
        d['n'] += 1
        if t['pnl'] > 0:
            d['w'] += 1
    for sym, d in per_coin.items():
        d['wr'] = 100.0 * d['w'] / d['n'] if d['n'] else 0.0

    return {
        'total': total,
        'win_rate': win_rate,
        'profit_factor': profit_factor,
        'net_pnl': net_pnl,
        'max_drawdown': max_dd,
        'avg_win': avg_win,
        'avg_loss': avg_loss,
        'expectancy': expectancy,
        'longs': 0,
        'shorts': total,  # structurally always short-perp/long-spot
        'monthly': monthly,
        'per_coin': per_coin,
        'quarterly': quarterly,
        'best_quarter': best_quarter,
        'best_quarter_excluded_pf': best_quarter_excluded_pf,
        'best_quarter_excluded_net_pnl': best_quarter_excluded_net_pnl,
    }


# ───────────────────────── Shard runner ─────────────────────────

def run_shard(shard_idx):
    t0 = time.time()
    symbols = ALL_SYMBOLS[shard_idx::NUM_SHARDS]
    all_trades = []
    with_data = []

    def work(sym):
        funding = fetch_symbol_funding(sym)
        if not funding:
            return sym, []
        marks = fetch_symbol_marks(sym)
        if not marks:
            return sym, []
        trades = backtest_symbol(sym, funding, marks)
        return sym, trades

    with ThreadPoolExecutor(max_workers=WORKERS) as ex:
        futures = {ex.submit(work, s): s for s in symbols}
        for fut in as_completed(futures):
            sym, trades = fut.result()
            if trades:
                with_data.append(sym)
                all_trades.extend(trades)

    if not with_data:
        print(f"ERROR: shard {shard_idx} got 0 symbols with data "
              f"(possible geo-block on data.binance.vision or fapi.binance.com "
              f"from this runner). Aborting shard with empty result.",
              file=sys.stderr)

    result = {
        'shard': shard_idx,
        'symbols': symbols,
        'with_data': with_data,
        'trades': all_trades,
        'stats': stats(all_trades),
        'elapsed': time.time() - t0,
    }
    with open(f"shard_{shard_idx}.json", "w") as f:
        json.dump(result, f)
    print(f"Shard {shard_idx}: {len(with_data)}/{len(symbols)} symbols, "
          f"{len(all_trades)} trades, {result['elapsed']:.1f}s")


# ───────────────────────── Merge ─────────────────────────

def merge_shards():
    all_trades = []
    all_symbols = []
    all_with_data = []
    for i in range(NUM_SHARDS):
        try:
            with open(f"shard_{i}.json") as f:
                d = json.load(f)
        except FileNotFoundError:
            print(f"WARNING: shard_{i}.json missing, skipping", file=sys.stderr)
            continue
        all_trades.extend(d['trades'])
        all_symbols.extend(d['symbols'])
        all_with_data.extend(d['with_data'])

    s = stats(all_trades)

    report = {
        'period': f"{START_YM[0]}-{START_YM[1]:02d} to {END_YM[0]}-{END_YM[1]:02d}",
        'symbols_attempted': len(all_symbols),
        'symbols_with_data': len(all_with_data),
        'config': {
            'ENTRY_PERCENTILE': ENTRY_PERCENTILE, 'EXIT_PERCENTILE': EXIT_PERCENTILE,
            'ROLLING_PERCENTILE_WINDOW': ROLLING_PERCENTILE_WINDOW,
            'MIN_ABSOLUTE_ENTRY_APR': MIN_ABSOLUTE_ENTRY_APR,
            'MIN_ABSOLUTE_EXIT_APR': MIN_ABSOLUTE_EXIT_APR,
            'MIN_HOLD_INTERVALS': MIN_HOLD_INTERVALS,
            'EXIT_CONFIRM_INTERVALS': EXIT_CONFIRM_INTERVALS,
            'CAPITAL': CAPITAL, 'LEVERAGE': LEVERAGE,
            'ALLOC_FRACTION': ALLOC_FRACTION,
            'FEE': FEE, 'SLIP': SLIP,
        },
        'stats': s,
        'trades': all_trades,
    }
    with open("backtest_report.json", "w") as f:
        json.dump(report, f)

    aggregate_usable = s['profit_factor'] >= 1.5 and s['win_rate'] >= 42.0
    # REGIME CHECK: aggregate PF/WR passing is necessary but not sufficient.
    # Require the strategy to still clear PF >= 1.0 (i.e. not a net loser)
    # with its single best quarter entirely removed -- this is what the
    # fixed-APR version failed (PF 11.9 aggregate, PF 0.96 ex-best-quarter).
    regime_robust = s['best_quarter_excluded_pf'] >= 1.0
    usable = aggregate_usable and regime_robust

    lines = []
    lines.append("FUNDING RATE ARBITRAGE BACKTEST SUMMARY")
    lines.append("=" * 50)
    lines.append(f"Period: {report['period']}")
    lines.append(f"Symbols attempted: {report['symbols_attempted']}  |  with data: {report['symbols_with_data']}")
    lines.append("")
    lines.append(f"Total trades:     {s['total']}")
    lines.append(f"Win rate:         {s['win_rate']:.2f}%")
    lines.append(f"Profit factor:    {s['profit_factor']:.3f}")
    lines.append(f"Net PnL:          ${s['net_pnl']:.2f}")
    lines.append(f"Max drawdown:     ${s['max_drawdown']:.2f}")
    lines.append(f"Avg win:          ${s['avg_win']:.2f}")
    lines.append(f"Avg loss:         ${s['avg_loss']:.2f}")
    lines.append(f"Expectancy/trade: ${s['expectancy']:.2f}")
    lines.append("")
    lines.append("REGIME ROBUSTNESS CHECK")
    lines.append("-" * 50)
    if s['best_quarter']:
        bq = s['quarterly'][s['best_quarter']]
        lines.append(f"Best quarter:                {s['best_quarter']}  "
                      f"(pnl=${bq['pnl']:.2f}, n={bq['n']}, pf={bq['pf']:.2f})")
        lines.append(f"Net PnL excluding that quarter:   ${s['best_quarter_excluded_net_pnl']:.2f}")
        lines.append(f"Profit factor excluding it:       {s['best_quarter_excluded_pf']:.3f}")
        lines.append(f"Regime-robust (ex-best-quarter PF >= 1.0): {'YES' if regime_robust else 'NO -- edge is concentrated in one window, not durable'}")
    else:
        lines.append("No quarterly data available.")
    lines.append("")
    lines.append(f"RECOMMENDATION: {'✅ USABLE' if usable else '❌ NOT USABLE'} "
                  f"(aggregate PF >= 1.5 and WR >= 42%, AND ex-best-quarter PF >= 1.0)")
    lines.append("")
    lines.append("QUARTERLY BREAKDOWN")
    lines.append("-" * 50)
    for qk in sorted(s['quarterly'].keys()):
        d = s['quarterly'][qk]
        marker = "  <- best quarter" if qk == s['best_quarter'] else ""
        lines.append(f"{qk}  pnl=${d['pnl']:.2f}  n={d['n']}  wr={d['wr']:.1f}%  pf={d['pf']:.2f}{marker}")
    lines.append("")
    lines.append("TOP 50 COINS BY NET PNL")
    lines.append("-" * 50)
    top = sorted(s['per_coin'].items(), key=lambda kv: kv[1]['pnl'], reverse=True)[:50]
    for sym, d in top:
        lines.append(f"{sym:<16} trades={d['n']:<5} wr={d['wr']:.1f}%  pnl=${d['pnl']:.2f}")
    lines.append("")
    lines.append("MONTHLY PNL")
    lines.append("-" * 50)
    for ym in sorted(s['monthly'].keys()):
        d = s['monthly'][ym]
        lines.append(f"{ym}  pnl=${d['pnl']:.2f}  n={d['n']}  w={d['w']}")

    with open("backtest_summary.txt", "w") as f:
        f.write("\n".join(lines))

    print("\n".join(lines))


# ───────────────────────── Entry point ─────────────────────────

if __name__ == "__main__":
    if len(sys.argv) < 2:
        print("Usage: python backtest.py <shard_idx|merge>", file=sys.stderr)
        sys.exit(1)
    arg = sys.argv[1]
    if arg == "merge":
        merge_shards()
    else:
        run_shard(int(arg))
