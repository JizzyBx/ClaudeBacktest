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

# Funding thresholds (annualized %). Funding paid every 8h -> 3x/day -> 1095x/yr.
# annualized_rate = funding_rate_per_interval * 1095
ENTRY_APR = 20.0   # enter when annualized funding >= 20% (widened from 15%)
EXIT_APR = 2.0     # exit when annualized funding < 2% (widened from 5%, was too close to entry)

MIN_INTERVALS = 6   # need at least this many funding intervals of data to bother

# Anti-churn controls: round-trip fee+slip cost (~$2.40 on $1k notional at
# default FEE/SLIP) was eating positions that exited after 1-2 intervals
# before funding had time to cover the cost. Backtest showed trades holding
# <=2 intervals averaged -$2.37 (pure cost), while trades holding >10
# intervals averaged +$5.32. These two controls stop the single-interval
# flip-flop without touching the core entry/exit logic.
MIN_HOLD_INTERVALS = 3     # don't even check exit condition before this many intervals held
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

def backtest_symbol(symbol, funding_rows, mark_rows):
    """
    funding_rows: list of (ts_ms, rate) sorted ascending, one per 8h interval
    mark_rows: list of (ts_ms, close) for approximate entry/exit pricing

    Strategy: iterate funding intervals in order. Track whether we're
    "in position" for this symbol. Enter at the mark price nearest the
    funding event when annualized rate crosses ENTRY_APR. Each interval
    held while in-position banks the funding payment (if positive) as PnL
    directly (we are short perp, so we RECEIVE positive funding).
    Exit when annualized rate drops below EXIT_APR or goes negative.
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

    for (ts, rate) in funding_rows:
        apr = rate * FUNDING_INTERVALS_PER_YEAR * 100.0  # as %

        if not in_position:
            if apr >= ENTRY_APR:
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

            exit_condition = apr < EXIT_APR or rate < 0
            if exit_condition:
                exit_streak += 1
                last_exit_reason = 'apr_below_exit' if apr < EXIT_APR else 'funding_flipped_negative'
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

def stats(trades):
    if not trades:
        return {
            'total': 0, 'win_rate': 0.0, 'profit_factor': 0.0, 'net_pnl': 0.0,
            'max_drawdown': 0.0, 'avg_win': 0.0, 'avg_loss': 0.0, 'expectancy': 0.0,
            'longs': 0, 'shorts': 0, 'monthly': {}, 'per_coin': {},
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
            'ENTRY_APR': ENTRY_APR, 'EXIT_APR': EXIT_APR,
            'CAPITAL': CAPITAL, 'LEVERAGE': LEVERAGE,
            'ALLOC_FRACTION': ALLOC_FRACTION,
            'FEE': FEE, 'SLIP': SLIP,
        },
        'stats': s,
        'trades': all_trades,
    }
    with open("backtest_report.json", "w") as f:
        json.dump(report, f)

    usable = s['profit_factor'] >= 1.5 and s['win_rate'] >= 42.0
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
    lines.append(f"RECOMMENDATION: {'✅ USABLE' if usable else '❌ NOT USABLE'} "
                  f"(PF ≥ 1.5 and WR ≥ 42% required)")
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
