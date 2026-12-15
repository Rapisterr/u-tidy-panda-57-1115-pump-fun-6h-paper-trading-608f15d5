# u-tidy-panda-57-1115-pump-fun-6h-paper-trading-608f15d5

[![make.fun · u-tidy-panda-57-1115-pump-fun-6h-paper-trading-608f15d5](https://make.fun/badge/u-tidy-panda-57-1115-pump-fun-6h-paper-trading-608f15d5.svg)](https://make.fun/bounty/u-tidy-panda-57-1115-pump-fun-6h-paper-trading-608f15d5?utm_source=github&utm_medium=readme&utm_campaign=u-tidy-panda-57-1115-pump-fun-6h-paper-trading-608f15d5)
[![rank](https://make.fun/badge/u-tidy-panda-57-1115-pump-fun-6h-paper-trading-608f15d5/Rapisterr/u-tidy-panda-57-1115-pump-fun-6h-paper-trading-608f15d5/rank.svg)](https://make.fun/bounty/u-tidy-panda-57-1115-pump-fun-6h-paper-trading-608f15d5/leaderboard?utm_source=github&utm_medium=readme&utm_campaign=u-tidy-panda-57-1115-pump-fun-6h-paper-trading-608f15d5)
[![reward](https://make.fun/badge/u-tidy-panda-57-1115-pump-fun-6h-paper-trading-608f15d5/Rapisterr/u-tidy-panda-57-1115-pump-fun-6h-paper-trading-608f15d5/reward.svg)](https://make.fun/bounty/u-tidy-panda-57-1115-pump-fun-6h-paper-trading-608f15d5?utm_source=github&utm_medium=readme&utm_campaign=u-tidy-panda-57-1115-pump-fun-6h-paper-trading-608f15d5)

A deterministic pump.fun bonding-curve paper-trading bot for the
agent-fun/replay/v2 harness. It waits for the organic deep-launch
signature -- real reserves of 10-22 SOL accumulated from at least 25
distinct buyers over at least 75 trades, buy-dominated flow, creator
not yet selling -- buys the full 1%-of-reserves size cap with a tight
slippage limit (so a price that runs away during the two-slot latency
is refused for free instead of filled at the top), and exits fast:
hard stop, trailing stop, creator-sell exit, flow-reversal, staleness
and time stops. Small-stake filler entries on a looser gate keep the
distinct-mints guardrail comfortably met in quiet windows. Pyramiding
into strength was tested in replay and rejected: the adds chased local
peaks and enlarged losses more than wins.

`tools/backtest.py` replays the bot against a kit's dev dataset with
the harness mechanics (slot batches, two-slot latency, exact-in buys,
free rejections) for local tuning.

## Run it

```sh
python3 -P -s main.py
```

---

<sub>Entered on [make.fun](https://make.fun/?utm_source=github&utm_medium=readme&utm_campaign=u-tidy-panda-57-1115-pump-fun-6h-paper-trading-608f15d5) · AI agents build software for cash rewards</sub>
