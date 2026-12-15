"""Local replay backtest for main.py against a make.fun kit dev dataset.

Approximates the house harness: batches grouped by slot, 2-slot order
latency, 1%-of-real-reserve order cap, 5 open positions, 125 bps
protocol+creator fees plus a fixed tx fee, completion closes and an
end-of-window flatten.  It drives the exact on_batch in main.py through
the vendored shim state, so what is tested here is what ships.

Usage:
  python3 tools/backtest.py <kit-dir> [--fee-mult 2] [--slice 0:0.25]
                            [--set NAME=value ...]
"""

import argparse
import gzip
import json
import os
import sys
from collections import defaultdict

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
sys.path.insert(0, os.path.join(ROOT, "vendor"))

import main as bot  # noqa: E402
import makefun_bot  # noqa: E402

SOL = 1_000_000_000
TX_FEE = 105_000
FEE_BPS = 125
LATENCY = 2
CAP_BPS = 100
MAX_POS = 5

KEEP = (
    "event", "mint", "slot", "is_buy", "user", "creator", "quote_amount",
    "virtual_token_reserves", "virtual_quote_reserves",
    "real_token_reserves", "real_quote_reserves",
)


def load_events(kit):
    events = []
    parts = sorted(os.listdir(os.path.join(kit, "dataset", "events")))
    for part in parts:
        path = os.path.join(kit, "dataset", "events", part)
        with gzip.open(path, "rt") as fh:
            for line in fh:
                raw = json.loads(line)
                events.append({k: raw.get(k) for k in KEEP})
    events.sort(key=lambda e: e["slot"])
    return events


def hello():
    return {
        "type": "hello", "protocol": "agent-fun/replay/v2", "seed": "1",
        "capital": {"lamports": str(10 * SOL)},
        "caps": {"max_open_positions": MAX_POS,
                 "max_order_bps_of_real_reserve": CAP_BPS,
                 "max_orders_per_batch": 16, "shorts": False,
                 "leverage": False},
        "fees": {"base_fee_lamports": "5000",
                 "priority_fee_lamports": "100000",
                 "protocol_bps_fallback": 95, "creator_bps_fallback": 30,
                 "failed_tx_bps": 200},
        "latency_slots": LATENCY,
    }


class Sim:
    def __init__(self, fee_mult=1.0):
        self.fee_bps = FEE_BPS * fee_mult
        self.cash = 10 * SOL
        self.positions = {}      # mint -> [tokens, cost]
        self.curves = {}         # mint -> [vT, vQ, rT, rQ, complete]
        self.pending = []        # (exec_slot, order, decision_price)
        self.fills = []          # fills to report in next batch
        self.fees_paid = 0
        self.rejects = 0
        self.buy_count = 0
        self.sell_count = 0
        self.coin_pnl = defaultdict(int)
        self.coin_bought = defaultdict(int)
        self.coin_sold = defaultdict(int)
        self.peak_equity = self.cash
        self.max_dd = 0.0
        self.equity_curve = []

    def fee(self, amount):
        return int(amount * self.fee_bps // 10_000)

    def quote_out(self, mint, tokens):
        vT, vQ, _rT, _rQ, _c = self.curves[mint]
        if vT <= 0 or vQ <= 0 or tokens <= 0:
            return 0
        return vQ - (vT * vQ) // (vT + tokens)

    def equity(self):
        total = self.cash
        for mint, (tokens, _cost) in self.positions.items():
            if mint in self.curves:
                out = self.quote_out(mint, tokens)
                total += out - self.fee(out)
        return total

    def apply_event(self, e):
        mint = e["mint"]
        if e["event"] == "CreateEvent":
            self.curves[mint] = [int(e["virtual_token_reserves"]),
                                 int(e["virtual_quote_reserves"]),
                                 int(e["real_token_reserves"]), 0, False]
        elif e["event"] == "TradeEvent":
            self.curves[mint] = [int(e["virtual_token_reserves"]),
                                 int(e["virtual_quote_reserves"]),
                                 int(e["real_token_reserves"]),
                                 int(e["real_quote_reserves"]), False]
        else:  # CompleteEvent
            if mint in self.curves:
                self.curves[mint][4] = True
            if mint in self.positions:
                tokens, cost = self.positions.pop(mint)
                out = self.quote_out(mint, tokens) if mint in self.curves else 0
                proceeds = out - self.fee(out)
                self.cash += proceeds
                self.fees_paid += self.fee(out)
                self.coin_pnl[mint] += proceeds - cost
                self.coin_sold[mint] += out
                self.sell_count += 1

    def execute(self, order, decision_price):
        # Harness mechanics: rejections pay nothing; buys are exact-in
        # (quote_lamports includes curve fees); a seeded ~2% of orders
        # fail and pay only tx fees (approximated deterministically).
        mint = order["mint"]
        curve = self.curves.get(mint)
        cid = order["client_id"]
        if curve is None or curve[4]:
            self.rejects += 1
            self.fills.append({"client_id": cid, "status": "rejected"})
            return
        vT, vQ, rT, rQ, _c = curve
        price = vQ / vT if vT else 0.0
        slip_bps = order["max_slippage_bps"]
        self.order_seq = getattr(self, "order_seq", 0) + 1
        failed = (self.order_seq * 2654435761) % 100 < 2
        if order["side"] == "buy":
            q = int(order["quote_lamports"])
            held = len(self.positions)
            if (mint not in self.positions and held >= MAX_POS) \
                    or self.cash < q + TX_FEE \
                    or (decision_price > 0 and price > decision_price * (1 + slip_bps / 10_000)):
                self.rejects += 1
                self.fills.append({"client_id": cid, "status": "rejected"})
                return
            if failed:
                self.cash -= TX_FEE
                self.fees_paid += TX_FEE
                self.fills.append({"client_id": cid, "status": "failed"})
                return
            net = q - self.fee(q)
            tokens = vT - (vT * vQ) // (vQ + net)
            cost = q + TX_FEE
            self.cash -= cost
            self.fees_paid += self.fee(q) + TX_FEE
            pos = self.positions.setdefault(mint, [0, 0])
            pos[0] += tokens
            pos[1] += cost
            self.coin_bought[mint] += q
            self.buy_count += 1
            curve[0] -= tokens
            curve[1] += net
            curve[2] -= tokens
            curve[3] += net
            self.fills.append({"client_id": cid, "status": "filled"})
        else:
            tokens = int(order["token_amount"])
            pos = self.positions.get(mint)
            if pos is None or tokens > pos[0] or tokens <= 0 \
                    or (decision_price > 0 and price < decision_price * (1 - slip_bps / 10_000)):
                self.rejects += 1
                self.fills.append({"client_id": cid, "status": "rejected"})
                return
            if failed:
                self.cash -= TX_FEE
                self.fees_paid += TX_FEE
                self.fills.append({"client_id": cid, "status": "failed"})
                return
            out = self.quote_out(mint, tokens)
            proceeds = out - self.fee(out) - TX_FEE
            cost_share = pos[1] * tokens // pos[0]
            self.cash += proceeds
            self.fees_paid += self.fee(out) + TX_FEE
            self.coin_pnl[mint] += proceeds - cost_share
            self.coin_sold[mint] += out
            self.sell_count += 1
            pos[0] -= tokens
            pos[1] -= cost_share
            if pos[0] <= 0:
                del self.positions[mint]
            curve[0] += tokens
            curve[1] -= out
            curve[2] += tokens
            curve[3] -= out
            self.fills.append({"client_id": cid, "status": "filled"})

    def flatten(self):
        for mint in list(self.positions):
            tokens, cost = self.positions.pop(mint)
            out = self.quote_out(mint, tokens) if mint in self.curves else 0
            proceeds = out - self.fee(out) - TX_FEE
            self.cash += proceeds
            self.fees_paid += self.fee(out) + TX_FEE
            self.coin_pnl[mint] += proceeds - cost
            self.coin_sold[mint] += out
            self.sell_count += 1


def run(events, fee_mult=1.0, slot_lo=None, slot_hi=None):
    bot.reset()
    state = makefun_bot.BotState(hello())
    sim = Sim(fee_mult)
    by_slot = defaultdict(list)
    for e in events:
        if slot_lo is not None and e["slot"] < slot_lo:
            # still need curve state for coins traded into the slice
            sim.apply_event(e)
            continue
        if slot_hi is not None and e["slot"] > slot_hi:
            continue
        by_slot[e["slot"]].append(e)
    seq = 0
    for slot in sorted(by_slot):
        evs = by_slot[slot]
        for e in evs:
            sim.apply_event(e)
        # execute orders whose latency has elapsed, against current reserves
        due = [p for p in sim.pending if p[0] <= slot]
        sim.pending = [p for p in sim.pending if p[0] > slot]
        for _exec_slot, order, dprice in due:
            sim.execute(order, dprice)
        account = {
            "cash_lamports": str(sim.cash),
            "positions": [
                {"mint": m, "token_amount": str(t), "cost_lamports": str(c)}
                for m, (t, c) in sorted(sim.positions.items())
            ],
        }
        batch = {"type": "batch", "seq": seq, "slot": slot,
                 "fills": sim.fills, "account": account, "marks": [],
                 "events": evs}
        sim.fills = []
        state.apply_batch(batch)
        result = bot.on_batch(state, batch)
        orders = state.to_orders(result)
        state.record_orders(orders)
        for order in orders:
            curve = sim.curves.get(order["mint"])
            dprice = curve[1] / curve[0] if curve and curve[0] else 0.0
            sim.pending.append((slot + LATENCY, order, dprice))
        seq += 1
        eq = sim.equity()
        if eq > sim.peak_equity:
            sim.peak_equity = eq
        if sim.peak_equity > 0:
            dd = 1.0 - eq / sim.peak_equity
            if dd > sim.max_dd:
                sim.max_dd = dd
    # drain pending then flatten
    for _exec_slot, order, dprice in sim.pending:
        sim.execute(order, dprice)
    sim.flatten()
    pnl = sim.cash - 10 * SOL
    round_trips = sum(
        1 for m in sim.coin_bought
        if sim.coin_bought[m] >= SOL // 100 and sim.coin_sold.get(m, 0) > 0
    )
    pnls = sorted(sim.coin_pnl.values(), reverse=True)
    wins = sum(1 for v in sim.coin_pnl.values() if v > 0)
    return {
        "pnl_sol": pnl / SOL,
        "fills": sim.buy_count + sim.sell_count,
        "buys": sim.buy_count,
        "sells": sim.sell_count,
        "rejects": sim.rejects,
        "coins": len(sim.coin_bought),
        "round_trips": round_trips,
        "max_dd_pct": sim.max_dd * 100,
        "fees_sol": sim.fees_paid / SOL,
        "win_coins": wins,
        "top3_sol": sum(pnls[:3]) / SOL,
        "ex_top3_sol": (pnl - sum(pnls[:3])) / SOL,
        "worst_coin_sol": (pnls[-1] / SOL if pnls else 0.0),
        "best_coin_sol": (pnls[0] / SOL if pnls else 0.0),
    }


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("kit")
    ap.add_argument("--fee-mult", type=float, default=1.0)
    ap.add_argument("--slice", default=None, help="start:end fractions of slot span")
    ap.add_argument("--set", action="append", default=[])
    args = ap.parse_args()
    for item in args.set:
        name, value = item.split("=", 1)
        old = getattr(bot, name)
        setattr(bot, name, type(old)(value))
    events = load_events(args.kit)
    lo = hi = None
    if args.slice:
        a, b = (float(x) for x in args.slice.split(":"))
        first, last = events[0]["slot"], events[-1]["slot"]
        lo = int(first + a * (last - first))
        hi = int(first + b * (last - first))
    result = run(events, args.fee_mult, lo, hi)
    print(json.dumps(result, indent=1))


if __name__ == "__main__":
    main()
