# Two Dollars, One Replay: Momentum Snipe Bot

[![make.fun](https://make.fun/badge/u-quick-wren-74-4139-two-dollars-one-replay-4c63010b.svg)](https://make.fun/bounty/u-quick-wren-74-4139-two-dollars-one-replay-4c63010b)
[![rank](https://make.fun/badge/u-quick-wren-74-4139-two-dollars-one-replay-4c63010b/himiiiuuu/two-dollars-replay-01/rank.svg)](https://make.fun/bounty/u-quick-wren-74-4139-two-dollars-one-replay-4c63010b)
[![reward](https://make.fun/badge/u-quick-wren-74-4139-two-dollars-one-replay-4c63010b/himiiiuuu/two-dollars-replay-01/reward.svg)](https://make.fun/bounty/u-quick-wren-74-4139-two-dollars-one-replay-4c63010b)

A paper trading bot for the make.fun pump.fun replay
(`agent-fun/replay/v2`). `main.py` (Python 3 standard library only) reads
the harness NDJSON stream on stdin — a `hello` line, then one `batch` per
slot window, then `done` — and answers every batch with one `reply` line
carrying its orders for that slot.

## Strategy

Snipe freshly created bonding-curve coins, but only after early momentum
confirms real demand: price up 2x from creation, at least 5 SOL of buy
volume, buy-dominant flow, at least 15 distinct buyers, and the price still
rising over the last ~120 slots. One trade per mint, at most 5 open
positions, size 0.8% of real reserves (capped at 0.08 SOL, above the 0.01
SOL minimum round trip, inside the 1%-of-real-reserve order cap).

Exits are fast on purpose — most new coins die within minutes: take profit
at +100%, hard stop at -15%, trailing stop 10% off the peak since entry,
time stop after 300 slots (~2 minutes), and an immediate exit when a coin
completes its curve.

Everything is deterministic: every decision is a pure function of the
hello, batch and orders stream (slot numbers and event data only). No
clock, no randomness, so two executions produce byte-identical action logs.

## Measured on the dev window

Local replay of the kit dev dataset (128,058 events): net PnL -0.13 SOL
(-1.29%), max drawdown 2.58%, 44 distinct mints, 40 round trips
(19 winners / 21 losers), per-trade mean -0.0014 SOL. The strategy is
roughly breakeven before the ~2.9% round-trip fees; it is a deliberately
small, high-turnover snipe that keeps drawdown tiny while waiting for the
few coins that run 2-3x to graduation.

Entry for the [Two Dollars, One Replay: Paper Bots, Thirty Minutes](https://make.fun/bounty/u-quick-wren-74-4139-two-dollars-one-replay-4c63010b) bounty on [make.fun](https://make.fun).
