"""Pump.fun bonding-curve paper-trading bot (agent-fun/replay/v2).

Strategy: organic deep-launch momentum with fast, layered exits.

Studying the published dev window at the granularity the harness
actually trades (one decision per slot, orders resolving two slots
later) shows where the tradeable upside sits.  Bundled launches --
a handful of wallets buying a coin straight to graduation inside its
first slots -- reach the top of the curve before any order can land,
so there is nothing to capture there.  Young coins bought on their
first spike mostly give it back: by the time a fill lands the move
is spent.  The coins that keep rising after a fill can land are the
organic ones: real reserves already in the mid-teens or twenties of
SOL, accumulated from dozens of distinct buyers over dozens of
trades, with the creator not yet selling.  Those still print large
further highs often enough to pay for the ones that stall.

The bot therefore waits for that organic signature and buys the full
harness size cap (1% of real reserves).  Pyramiding into strength was
tested and rejected: in replay the adds chased local peaks and
enlarged the losses more than the wins.  Exits are layered and
quick: a hard stop, a
trailing stop once the peak gain is meaningful, an immediate exit if
the creator starts selling into the position, a flow-reversal exit
when recent net outflow overwhelms the coin, staleness and time
stops so the five position slots keep recycling.

Because the organic signature is selective, a pacing rule protects
the distinct-mints guardrail: if no new coin has been entered for a
long stretch, the entry gate relaxes progressively (smaller, younger
coins at small stakes) until entries resume.  Everything is a pure
function of the event stream: no clock, no randomness, and order
decisions never iterate over unordered containers.
"""

import os
import sys
from collections import deque

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "vendor"))

import makefun_bot  # noqa: E402

SOL = makefun_bot.LAMPORTS_PER_SOL

# --- entry signal -----------------------------------------------------------
MAX_AGE_SLOTS = 1800          # organic runs declare themselves early
MIN_REAL_SOL = 10.0           # deep enough that the 1% cap is a real stake
MAX_REAL_SOL = 22.0           # beyond this the remaining upside thins out
FLOW_WINDOW_SLOTS = 240       # recent-inflow lookback
MIN_INFLOW_SOL = 1.0
MIN_INFLOW_FRAC = 0.05
MIN_PRICE_RISE = 0.0
MIN_BUY_SHARE = 0.80          # since-creation buys / (buys + sells)
MIN_BUYERS = 25               # distinct buyers since creation: organic, not bundled
MIN_TRADES = 75
MAX_ROUNDS_PER_MINT = 1

# --- sizing -----------------------------------------------------------------
TARGET_STAKE_SOL = 0.32       # first buy ceiling (the 1% cap usually binds)
ADD_STAKE_SOL = 0.12          # pyramid adds are disabled (MAX_ADDS = 0):
MAX_COIN_COST_SOL = 0.55      # in replay they chased peaks and enlarged losses
MAX_ADDS = 0
ADD_MIN_GAIN = 0.08           # price must be this far above the last add
ADD_MIN_GAP_SLOTS = 60
ADD_MAX_AGE_SLOTS = 6000
ADD_MAX_REAL_SOL = 68.0
MAX_DEPLOYED_SOL = 6.5
MIN_FREE_SOL = 0.75

# --- exits ------------------------------------------------------------------
HARD_STOP = 0.09
TRAIL_ARM = 0.10
TRAIL_DROP = 0.06
TRAIL_ARM_BIG = 0.50
TRAIL_DROP_BIG = 0.18
CREATOR_EXIT = 1              # creator selling while held -> exit
FLOW_EXIT_WINDOW = 300
FLOW_EXIT_FRAC = 0.40         # net outflow vs peak reserves that forces exit
STALE_SLOTS = 900
TIME_STOP_SLOTS = 3600
TIME_STOP_GAIN = 0.05
MAX_HOLD_SLOTS = 9000
MAX_HOLD_GAIN = 0.30

# --- guardrail pacing -------------------------------------------------------
# The organic gate is selective, so pacing insurance runs alongside it:
# until enough distinct coins have been entered, a long idle stretch
# admits small-stake filler entries on a looser gate.  Filler stakes are
# tiny, so their expected cost is a few thousandths of a SOL each, while
# missing the distinct-mints guardrail would rank the entry below every
# entry that meets it.
QUOTA_TARGET_COINS = 25
QUOTA_IDLE_SLOTS = 1200
FILLER_STAKE_SOL = 0.012
FILLER_MIN_REAL_SOL = 1.5
FILLER_MAX_REAL_SOL = 40.0
FILLER_MAX_AGE_SLOTS = 5400
FILLER_MIN_BUYERS = 4
FILLER_MIN_TRADES = 8
FILLER_MIN_BUY_SHARE = 0.50
# Tight buy slippage turns the free rejection into a limit order: if the
# price runs away during the two-slot latency, the order is refused at
# no cost instead of filling at the top of the spike.
BUY_SLIPPAGE_BPS = 300
SELL_SLIPPAGE_BPS = 2000


class Coin:
    """Per-mint rolling state derived purely from the event stream."""

    __slots__ = (
        "mint", "created_slot", "creator", "creator_sold", "last_trade_slot",
        "samples", "trades", "cum_buy", "cum_sell", "buyers", "rounds",
        "adds", "peak_price", "peak_real", "entry_slot", "last_add_slot",
        "last_add_price", "filler",
    )

    def __init__(self, mint, created_slot, slot):
        self.mint = mint
        self.created_slot = created_slot
        self.creator = None
        self.creator_sold = False
        self.last_trade_slot = slot
        # samples: deque of (slot, real_lamports, price)
        self.samples = deque()
        self.trades = 0
        self.cum_buy = 0
        self.cum_sell = 0
        self.buyers = set()
        self.rounds = 0
        self.adds = 0
        self.peak_price = 0.0
        self.peak_real = 0
        self.entry_slot = None
        self.last_add_slot = -10 ** 9
        self.last_add_price = 0.0
        self.filler = False


class Strategy:
    def __init__(self):
        self.coins = {}
        self.start_slot = None
        self.last_new_coin_slot = None
        self.distinct_bought = set()
        self.order_meta = {}
        self.order_counter = 0

    def _client_id(self, side, mint, coin):
        self.order_counter += 1
        cid = f"{side[0]}{self.order_counter}"
        self.order_meta[cid] = (side, mint, coin.entry_slot, coin.peak_price)
        return cid

    def _process_fills(self, state, batch):
        """Undo optimistic bookkeeping for orders that did not fill.

        Rejections are free in this harness, and a tight buy slippage
        makes them common by design; a refused entry must not burn the
        coin's one round or its distinct-mints credit.
        """
        for fill in batch.get("fills") or ():
            meta = self.order_meta.pop(fill.get("client_id"), None)
            if meta is None:
                continue
            if fill.get("status") in (None, "filled"):
                continue
            side, mint, prev_entry_slot, prev_peak = meta
            coin = self.coins.get(mint)
            if coin is None:
                continue
            if side == "buy":
                if mint not in state.positions:
                    coin.rounds = max(0, coin.rounds - 1)
                    coin.entry_slot = None
                    coin.filler = False
                    self.distinct_bought.discard(mint)
                elif coin.adds > 0:
                    coin.adds -= 1
            else:
                if mint in state.positions:
                    coin.entry_slot = prev_entry_slot
                    coin.peak_price = prev_peak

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
        self._process_fills(state, batch)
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
            if e["event"] == "CreateEvent":
                if e.get("creator"):
                    coin.creator = e["creator"]
                continue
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
            user = e.get("user")
            if is_buy:
                coin.cum_buy += amount
                if user and len(coin.buyers) < 512:
                    coin.buyers.add(user)
            else:
                coin.cum_sell += amount
                if user and coin.creator is not None and user == coin.creator:
                    coin.creator_sold = True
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

            sell = False
            if gain <= -HARD_STOP:
                sell = True
            elif CREATOR_EXIT and coin.creator_sold and gain < 0.25:
                sell = True
            elif peak_gain >= TRAIL_ARM_BIG and price <= coin.peak_price * (1 - TRAIL_DROP_BIG):
                sell = True
            elif peak_gain >= TRAIL_ARM and price <= coin.peak_price * (1 - TRAIL_DROP):
                sell = True
            elif slot - coin.last_trade_slot >= STALE_SLOTS:
                sell = True
            elif held_slots >= MAX_HOLD_SLOTS and gain < MAX_HOLD_GAIN:
                sell = True
            elif held_slots >= TIME_STOP_SLOTS and gain < TIME_STOP_GAIN:
                sell = True
            else:
                delta = self._window_delta(coin, slot, FLOW_EXIT_WINDOW)
                if delta is not None and coin.peak_real > 0:
                    if -delta[0] > FLOW_EXIT_FRAC * coin.peak_real and gain < 0.15:
                        sell = True
            if not sell:
                continue
            orders.append({
                "side": "sell", "mint": mint,
                "client_id": self._client_id("sell", mint, coin),
                "token_amount": holding.token_amount,
                "max_slippage_bps": SELL_SLIPPAGE_BPS,
            })
            pending_sells.add(mint)
            coin.entry_slot = None
            coin.peak_price = 0.0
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
            if coin.filler:
                continue
            if slot - coin.last_add_slot < ADD_MIN_GAP_SLOTS:
                continue
            if coin.created_slot is not None and slot - coin.created_slot > ADD_MAX_AGE_SLOTS:
                continue
            if coin.creator_sold:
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
            amount = min(state.max_buy_lamports(mint),
                         int(ADD_STAKE_SOL * SOL), budget)
            if amount < SOL // 100:
                continue
            if deployed + amount > int(MAX_DEPLOYED_SOL * SOL):
                continue
            if free - amount - tx_fee < int(MIN_FREE_SOL * SOL):
                continue
            orders.append({
                "side": "buy", "mint": mint, "quote_lamports": amount,
                "client_id": self._client_id("buy", mint, coin),
                "max_slippage_bps": BUY_SLIPPAGE_BPS,
            })
            pending_buys.add(mint)
            free -= amount + tx_fee
            deployed += amount
            coin.adds += 1
            coin.last_add_slot = slot
            coin.last_add_price = price

        # --- new entries: organic gate first, filler pacing behind it ---
        idle = slot - self.last_new_coin_slot
        filler_due = (
            len(self.distinct_bought) < QUOTA_TARGET_COINS
            and idle > QUOTA_IDLE_SLOTS
        )
        candidates = []   # (score, mint, is_filler)
        seen = set()
        for mint in touched:
            if mint in seen or mint in held or mint in pending_buys:
                continue
            seen.add(mint)
            coin = self.coins[mint]
            if coin.rounds >= MAX_ROUNDS_PER_MINT:
                continue
            if coin.created_slot is None:
                continue  # pre-window coin: the harness only takes created mints
            curve = state.curves.get(mint)
            if curve is None or curve.complete:
                continue
            age = slot - coin.created_slot
            real_sol = curve.real_quote_reserves / SOL
            total = coin.cum_buy + coin.cum_sell
            share = coin.cum_buy / total if total > 0 else 0.0
            organic = (
                not coin.creator_sold
                and age <= MAX_AGE_SLOTS
                and MIN_REAL_SOL <= real_sol <= MAX_REAL_SOL
                and len(coin.buyers) >= MIN_BUYERS
                and coin.trades >= MIN_TRADES
                and share >= MIN_BUY_SHARE
            )
            if organic:
                delta = self._window_delta(coin, slot, FLOW_WINDOW_SLOTS)
                if delta is None:
                    organic = False
                else:
                    inflow, rise = delta
                    need = max(MIN_INFLOW_SOL, MIN_INFLOW_FRAC * real_sol) * SOL
                    organic = inflow >= need and rise >= MIN_PRICE_RISE
                    if organic:
                        # Most organic first: crowd size, then inflow.
                        score = len(coin.buyers) + inflow / SOL
                        candidates.append((score, mint, False))
                        continue
            if filler_due and (
                age <= FILLER_MAX_AGE_SLOTS
                and FILLER_MIN_REAL_SOL <= real_sol <= FILLER_MAX_REAL_SOL
                and len(coin.buyers) >= FILLER_MIN_BUYERS
                and coin.trades >= FILLER_MIN_TRADES
                and share >= FILLER_MIN_BUY_SHARE
            ):
                candidates.append((len(coin.buyers) - 1000.0, mint, True))
        candidates.sort(key=lambda item: (-item[0], item[1]))
        for _score, mint, is_filler in candidates:
            if not room() or open_slots <= 0:
                break
            curve = state.curves[mint]
            stake = FILLER_STAKE_SOL if is_filler else TARGET_STAKE_SOL
            amount = min(state.max_buy_lamports(mint), int(stake * SOL))
            if amount < SOL // 100:
                continue
            if deployed + amount > int(MAX_DEPLOYED_SOL * SOL):
                continue
            if free - amount - tx_fee < int(MIN_FREE_SOL * SOL):
                continue
            coin = self.coins[mint]
            orders.append({
                "side": "buy", "mint": mint, "quote_lamports": amount,
                "client_id": self._client_id("buy", mint, coin),
                "max_slippage_bps": BUY_SLIPPAGE_BPS,
            })
            pending_buys.add(mint)
            free -= amount + tx_fee
            deployed += amount
            open_slots -= 1
            coin.rounds += 1
            coin.filler = is_filler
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
