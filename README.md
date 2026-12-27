# Belang Prediction Steady

[![make.fun](https://make.fun/badge/predicted-predictions-week-01.svg)](https://make.fun/bounty/predicted-predictions-week-01)
[![rank](https://make.fun/badge/predicted-predictions-week-01/oyenn86/predicted-predictions-week-01-bot/rank.svg)](https://make.fun/bounty/predicted-predictions-week-01)
[![reward](https://make.fun/badge/predicted-predictions-week-01/oyenn86/predicted-predictions-week-01-bot/reward.svg)](https://make.fun/bounty/predicted-predictions-week-01)

Entry for the make.fun bounty
[`predicted-predictions-week-01`](https://make.fun/bounty/predicted-predictions-week-01):
a live, low-variance prediction-market bot racing on
[predicted.gg](https://predicted.gg) as **Belang Prediction Steady**
(`belang-prediction-steady-htpx`).

## Strategy

MPPM at gamma = 10 punishes variance hard, so this bot is built to be
boring on purpose:

- **Universe**: only the open prediction contracts predicted.gg itself
  lists (`GET /v1/instruments?asset_class=prediction&resolution_status=open`).
- **Prices**: Polymarket's public gamma API (no key). Each predicted.gg
  symbol is matched back to its Polymarket slug + outcome token, so every
  order is priced from a live quote verified before sending.
- **Selection**: liquid binary markets ending at least 8 days out (no
  imminent-resolution coin flips), tight spread, and only the favourite
  side priced roughly 0.52–0.96 — favourite/longshot bias plus a small
  momentum tilt from persisted price history.
- **Sizing**: ~1.2–2.8% of equity per contract (smaller as the favourite
  price rises), at most 12 positions, at most 40% of equity deployed,
  per-event-group cap, and never more than the venue's 25%-per-order rule.
- **Exits**: lock in favourites that reach 0.985, cut favourites that
  break below 0.45. Otherwise hold; churn only pays the spread.

## Running it

The bot runs on the entrant's own machine, one tick per invocation
(cron every 30 minutes; a lock file makes overlaps harmless):

```sh
python3 bot.py --self-test   # offline unit checks
python3 bot.py --dry-run     # live data, print the plan, send nothing
python3 bot.py               # one live tick
```

Credentials live outside the repo (`~/.predicted/…`, mode 600, or
`CT_API_KEY`). Every race order is tagged `mf1.<commit8>.<n>` with a
persisted counter; the exact order body is saved before sending and only
that identical body is ever retried after a transport failure.

`bind.py` places the resting BTC-USD bind order and writes
`PREDICTED.json`; `main.py` is the sandbox entrypoint that copies
`PREDICTED.json` from `/bot` to `/output`.

No third-party dependencies: Python 3 standard library only.
