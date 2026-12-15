"""Pump.fun bonding-curve paper-trading bot (agent-fun/replay/v2).

Strategy: young-coin momentum sniping with pyramided adds and fast,
layered exits.

On the published dev window, almost all of the upside in pump.fun
curves is concentrated in the first couple of minutes of a coin's
life: a coin that quickly accumulates a few SOL of real reserves with
buys dominating volume typically spikes far above its early price
before collapsing back, while older or slower coins mostly bleed.
Graduations, by contrast, overwhelmingly happen inside the creation
slot itself (bundled launches), so there is nothing to harvest there.

The bot therefore only enters young coins (a few hundred slots old)
whose real reserves have already reached a meaningful level through
buy-dominated flow.  The harness caps any order at 1% of a coin's
real reserves, so the first buy is small by construction; winners are
pyramided with further cap-sized adds as reserves (and the cap) grow,
which concentrates capital in the coins that keep running while
losers are stopped out at their small initial stake.

Exits are deliberately fast because the median young coin gives back
its spike: a hard stop, a trailing stop that arms once the peak gain
is meaningful, partial take-profits into strength, a flow-reversal
exit when recent net outflow overwhelms the coin, a staleness exit
when trading dries up, and time stops so the five position slots keep
recycling into fresh launches.  If no new coin has been entered for a
long stretch the entry gate relaxes progressively, so the
distinct-mints round-trip guardrail is met with margin even in a
quiet final window.

Everything is a pure function of the event stream: no clock, no
randomness, and order decisions never iterate over unordered
containers.
"""

import os
import sys
from collections import deque

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "vendor"))

import makefun_bot  # noqa: E402

SOL = makefun_bot.LAMPORTS_PER_SOL

# --- entry signal -----------------------------------------------------------
MAX_AGE_SLOTS = 700           # only coins this young (slots since creation)
MIN_REAL_SOL = 2.2            # reserves must already be meaningful
MAX_REAL_SOL = 16.0           # beyond this the early spike is usually spent
FLOW_WINDOW_SLOTS = 240       # recent-inflow lookback
MIN_INFLOW_SOL = 0.8
MIN_INFLOW_FRAC = 0.22        # inflow vs current reserves
MIN_PRICE_RISE = 0.06         # price must confirm the inflow
MIN_BUY_SHARE = 0.82          # since-creation buys / (buys + sells)
MAX_ROUNDS_PER_MINT = 1

# --- sizing -----------------------------------------------------------------
CAP_FRACTION = 0.92           # stay under the 1% cap so latency rejects are rare
TARGET_STAKE_SOL = 0.22       # first buy ceiling (cap usually binds first)
ADD_STAKE_SOL = 0.30          # pyramid add ceiling
MAX_COIN_COST_SOL = 1.10      # total cost budget per coin
MAX_ADDS = 6
ADD_MIN_GAIN = 0.07           # price must be this far above the last add
ADD_MIN_GAP_SLOTS = 60
ADD_MAX_AGE_SLOTS = 2600
ADD_MAX_REAL_SOL = 62.0
MAX_DEPLOYED_SOL = 6.0
MIN_FREE_SOL = 0.75

# --- exits ------------------------------------------------------------------
HARD_STOP = 0.16
TRAIL_ARM = 0.14
TRAIL_DROP = 0.11
TRAIL_ARM_BIG = 0.45
TRAIL_DROP_BIG = 0.18
TAKE_PROFIT_1 = 0.35          # sell 40% here
TAKE_PROFIT_2 = 0.90          # sell half the remainder here
FLOW_EXIT_WINDOW = 180
FLOW_EXIT_FRAC = 0.35         # net outflow vs peak reserves that forces exit
STALE_SLOTS = 600
TIME_STOP_SLOTS = 1600
TIME_STOP_GAIN = 0.08
MAX_HOLD_SLOTS = 4200
MAX_HOLD_GAIN = 0.30

# --- guardrail pacing -------------------------------------------------------
QUOTA_RELAX_AFTER_SLOTS = 4200
BUY_SLIPPAGE_BPS = 1500
SELL_SLIPPAGE_BPS = 2000


class Coin:
    """Per-mint rolling state derived purely from the event stream."""

    __slots__ = (
        "mint", "created_slot", "last_trade_slot", "samples", "trades",
        "cum_buy", "cum_sell", "rounds", "adds", "last_exit_slot",
        "peak_price", "peak_real", "entry_slot", "last_add_slot",
        "last_add_price", "tp_stage",
    )

    def __init__(self, mint, created_slot, slot):
        self.mint = mint
        self.created_slot = created_slot
        self.last_trade_slot = slot
        # samples: deque of (slot, real_lamports, price)
        self.samples = deque()
        self.trades = 0
        self.cum_buy = 0
        self.cum_sell = 0
        self.rounds = 0
        self.adds = 0
        self.last_exit_slot = -10 ** 9
        self.peak_price = 0.0
        self.peak_real = 0
        self.entry_slot = None
        self.last_add_slot = -10 ** 9
        self.last_add_price = 0.0
        self.tp_stage = 0


class Strategy:
    def __init__(self):
        self.coins = {}
        self.start_slot = None
        self.last_new_coin_slot = None
        self.distinct_bought = set()

    def _coin(self, mint, created_slot, slot):
        coin = self.coins.get(mint)
        if coin is None:
            coin = Coin(mint, created_slot, slot)
            self.coins[mint] = coin
        elif coin.created_slot is None and created_slot is not None:
            coin.created_slot = created_slot
        return coin

    @staticmethod
    def _price(curve):
        if curve is None or curve.virtual_token_reserves <= 0:
            return 0.0
        return curve.virtual_quote_reserves / curve.virtual_token_reserves

    @staticmethod
    def _window_delta(coin, slot, window):
        """(reserve delta lamports, price rise) over the lookback, or None."""
        samples = coin.samples
        if len(samples) < 2:
            return None
        cutoff = slot - window
        base = samples[0]
        for s in samples:
            if s[0] <= cutoff:
                base = s
            else:
                break
        latest = samples[-1]
        rise = (latest[2] / base[2] - 1.0) if base[2] > 0 else 0.0
        return latest[1] - base[1], rise

    def on_batch(self, state, batch):
        slot = batch["slot"]
        if self.start_slot is None:
            self.start_slot = slot
            self.last_new_coin_slot = slot
        caps = state.hello["caps"]
        max_orders = caps["max_orders_per_batch"]
        tx_fee = state.tx_fee_lamports()
        free = state.free_cash_lamports()
        orders = []
        touched = []

        for e in batch["events"]:
            mint = e["mint"]
            curve = state.curves.get(mint)
            created = curve.created_slot if curve is not None else None
            coin = self._coin(mint, created, slot)
            if e["event"] != "TradeEvent":
                continue
            price = self._price(curve)
            real = curve.real_quote_reserves if curve is not None else 0
            amount = 0
            raw = e.get("quote_amount") or e.get("sol_amount")
            if raw is not None:
                try:
                    amount = int(raw)
                except (TypeError, ValueError):
                    amount = 0
            is_buy = e.get("is_buy")
            if is_buy is None and coin.samples:
                is_buy = real >= coin.samples[-1][1]
            if is_buy:
                coin.cum_buy += amount
            else:
                coin.cum_sell += amount
            coin.samples.append((slot, real, price))
            coin.trades += 1
            coin.last_trade_slot = slot
            if real > coin.peak_real:
                coin.peak_real = real
            touched.append(mint)
            horizon = slot - max(FLOW_WINDOW_SLOTS, FLOW_EXIT_WINDOW) - 50
            samples = coin.samples
            while len(samples) > 2 and samples[1][0] < horizon:
                samples.popleft()

        held = state.positions
        deployed = sum(h.cost_lamports for h in held.values())
        open_slots = caps["max_open_positions"] - state.committed_position_count()
        pending_buys = {
            p.order["mint"] for p in state.pending.values() if p.order["side"] == "buy"
        }
        pending_sells = {
            p.order["mint"] for p in state.pending.values() if p.order["side"] == "sell"
        }

        def room():
            return len(orders) < max_orders

        # --- exits first ---
        for mint in sorted(held):
            if not room():
                break
            if mint in pending_sells:
                continue
            curve = state.curves.get(mint)
            if curve is None or curve.complete:
                continue
            coin = self._coin(mint, curve.created_slot, slot)
            price = self._price(curve)
            if price <= 0:
                continue
            holding = held[mint]
            avg_entry = holding.cost_lamports / holding.token_amount
            gain = price / avg_entry - 1.0 if avg_entry > 0 else 0.0
            if coin.entry_slot is None:
                coin.entry_slot = slot
                coin.peak_price = price
            if price > coin.peak_price:
                coin.peak_price = price
            peak_gain = coin.peak_price / avg_entry - 1.0 if avg_entry > 0 else 0.0
            held_slots = slot - coin.entry_slot

            sell_frac = 0.0
            if gain <= -HARD_STOP:
                sell_frac = 1.0
            elif peak_gain >= TRAIL_ARM_BIG and price <= coin.peak_price * (1 - TRAIL_DROP_BIG):
                sell_frac = 1.0
            elif peak_gain >= TRAIL_ARM and price <= coin.peak_price * (1 - TRAIL_DROP):
                sell_frac = 1.0
            elif gain >= TAKE_PROFIT_2 and coin.tp_stage < 2:
                sell_frac = 0.5
                coin.tp_stage = 2
            elif gain >= TAKE_PROFIT_1 and coin.tp_stage < 1:
                sell_frac = 0.4
                coin.tp_stage = 1
            elif slot - coin.last_trade_slot >= STALE_SLOTS:
                sell_frac = 1.0
            elif held_slots >= MAX_HOLD_SLOTS and gain < MAX_HOLD_GAIN:
                sell_frac = 1.0
            elif held_slots >= TIME_STOP_SLOTS and gain < TIME_STOP_GAIN:
                sell_frac = 1.0
            else:
                delta = self._window_delta(coin, slot, FLOW_EXIT_WINDOW)
                if delta is not None and coin.peak_real > 0:
                    if -delta[0] > FLOW_EXIT_FRAC * coin.peak_real and gain < 0.15:
                        sell_frac = 1.0
            if sell_frac <= 0:
                continue
            tokens = int(holding.token_amount * sell_frac)
            if tokens <= 0:
                continue
            orders.append({
                "side": "sell", "mint": mint, "token_amount": tokens,
                "max_slippage_bps": SELL_SLIPPAGE_BPS,
            })
            pending_sells.add(mint)
            if sell_frac >= 1.0:
                coin.last_exit_slot = slot
                coin.entry_slot = None
                coin.peak_price = 0.0
                coin.tp_stage = 0
                coin.adds = 0
                deployed -= holding.cost_lamports

        # --- pyramid adds on held winners ---
        for mint in sorted(held):
            if not room():
                break
            if mint in pending_buys or mint in pending_sells:
                continue
            coin = self.coins.get(mint)
            if coin is None or coin.entry_slot is None or coin.adds >= MAX_ADDS:
                continue
            if slot - coin.last_add_slot < ADD_MIN_GAP_SLOTS:
                continue
            if coin.created_slot is not None and slot - coin.created_slot > ADD_MAX_AGE_SLOTS:
                continue
            curve = state.curves.get(mint)
            if curve is None or curve.complete:
                continue
            if curve.real_quote_reserves / SOL > ADD_MAX_REAL_SOL:
                continue
            price = self._price(curve)
            if coin.last_add_price <= 0 or price < coin.last_add_price * (1 + ADD_MIN_GAIN):
                continue
            holding = held[mint]
            budget = int(MAX_COIN_COST_SOL * SOL) - holding.cost_lamports
            cap = int(state.max_buy_lamports(mint) * CAP_FRACTION)
            amount = min(cap, int(ADD_STAKE_SOL * SOL), budget)
            if amount < SOL // 100:
                continue
            if deployed + amount > int(MAX_DEPLOYED_SOL * SOL):
                continue
            if free - amount - tx_fee < int(MIN_FREE_SOL * SOL):
                continue
            orders.append({
                "side": "buy", "mint": mint, "quote_lamports": amount,
                "max_slippage_bps": BUY_SLIPPAGE_BPS,
            })
            pending_buys.add(mint)
            free -= amount + tx_fee
            deployed += amount
            coin.adds += 1
            coin.last_add_slot = slot
            coin.last_add_price = price

        # --- new entries ---
        relax = 1.0
        idle = slot - self.last_new_coin_slot
        if idle > QUOTA_RELAX_AFTER_SLOTS:
            relax = max(0.4, 1.0 - (idle - QUOTA_RELAX_AFTER_SLOTS) / 12000.0)
        candidates = []
        seen = set()
        for mint in touched:
            if mint in seen or mint in held or mint in pending_buys:
                continue
            seen.add(mint)
            coin = self.coins[mint]
            if coin.rounds >= MAX_ROUNDS_PER_MINT:
                continue
            if coin.created_slot is None:
                continue  # pre-window coin: age unknown, not a young launch
            age = slot - coin.created_slot
            if age > MAX_AGE_SLOTS / relax:
                continue
            curve = state.curves.get(mint)
            if curve is None or curve.complete:
                continue
            real_sol = curve.real_quote_reserves / SOL
            if real_sol < MIN_REAL_SOL * relax or real_sol > MAX_REAL_SOL:
                continue
            total = coin.cum_buy + coin.cum_sell
            share = coin.cum_buy / total if total > 0 else 0.0
            if share < MIN_BUY_SHARE - (1.0 - relax) * 0.2:
                continue
            delta = self._window_delta(coin, slot, FLOW_WINDOW_SLOTS)
            if delta is None:
                continue
            inflow, rise = delta
            need = max(MIN_INFLOW_SOL * relax, MIN_INFLOW_FRAC * relax * real_sol) * SOL
            if inflow < need or rise < MIN_PRICE_RISE * relax:
                continue
            # Fastest reserve accumulation first.
            score = real_sol / max(age, 20) + inflow / SOL
            candidates.append((score, mint))
        candidates.sort(key=lambda item: (-item[0], item[1]))
        for _score, mint in candidates:
            if not room() or open_slots <= 0:
                break
            curve = state.curves[mint]
            cap = int(state.max_buy_lamports(mint) * CAP_FRACTION)
            amount = min(cap, int(TARGET_STAKE_SOL * SOL))
            if amount < SOL // 100:
                continue
            if deployed + amount > int(MAX_DEPLOYED_SOL * SOL):
                continue
            if free - amount - tx_fee < int(MIN_FREE_SOL * SOL):
                continue
            coin = self.coins[mint]
            orders.append({
                "side": "buy", "mint": mint, "quote_lamports": amount,
                "max_slippage_bps": BUY_SLIPPAGE_BPS,
            })
            pending_buys.add(mint)
            free -= amount + tx_fee
            deployed += amount
            open_slots -= 1
            coin.rounds += 1
            coin.entry_slot = slot
            coin.last_add_slot = slot
            coin.last_add_price = self._price(curve)
            coin.peak_price = coin.last_add_price
            coin.peak_real = max(coin.peak_real, curve.real_quote_reserves)
            if mint not in self.distinct_bought:
                self.distinct_bought.add(mint)
                self.last_new_coin_slot = slot
        return orders


STRATEGY = Strategy()


def on_batch(state, batch):
    return STRATEGY.on_batch(state, batch)


def reset():
    """Fresh strategy state (used by the local backtest tool)."""
    global STRATEGY
    STRATEGY = Strategy()
    return STRATEGY


if __name__ == "__main__":
    makefun_bot.run(on_batch)
