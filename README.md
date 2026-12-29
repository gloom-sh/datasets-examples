# Gloom Datasets research examples

Open a notebook in Jupyter with a Python 3.11+ kernel and choose Run All. The examples use the standard library and fetch public samples at runtime. No key is required.

- [Monitor 5-year CDS levels](credit-monitor.ipynb)
- [Rank Hong Kong custody changes](hong-kong-custody.ipynb)
- [Measure Taiwan revenue acceleration](taiwan-revenue.ipynb)
- [Trace a Korean company’s supply chain](korean-supply-chain.ipynb)
- [Check the next twelve months of debt](refinancing.ipynb)

## Work with your own tickers

Get a [Datasets key](https://gloom.sh/datasets/console) and set GLOOM_DATASETS_KEY in your environment before starting Jupyter. Each notebook has a LIVE switch and an editable path. Live calls count against your plan. Check [coverage, history and usage rights](https://gloom.sh/datasets/research?utm_source=github&utm_medium=examples) and the [credit schedule](https://gloom.sh/datasets/docs/credits) first. Keep keys out of notebook cells and clear outputs before sharing.

## Reconnect a live stream

Install `websockets>=14` and set GLOOM_DATASETS_KEY for a plan with real-time access. Run `python stream.py SPY AAPL` for finalized US equity bars as JSON lines. It resubscribes on restart, deduplicates replayed bars and prints gap notices to standard error. Quotes resume at current values. The client keeps its checkpoint in memory for the running process.

Add `--repair` to request REST bars after a gap. This spends credits. The client checks regular, extended and overnight sessions and replaces only completed minutes. It reports empty or partial results and stops automatic repair for gaps over a day. Missing minutes can mean there were no qualifying trades. Store by symbol, UTC time and session since repairs may arrive out of order.

## Stay connected with two streams

With the same `websockets`, key and Python 3.11+, replace `SYMBOLS`, `CHAINS` and `use` at the top of [two_streams.py](two_streams.py), then run `python two_streams.py`. It opens two streams with the same subscriptions and merges their quotes, option chains and one-minute bars, so one keeps delivering when the other drops without warning. It prints gap notices and does not repair them.

A pair takes two places in your limits for each symbol and chain. It does not protect against a fault that hits both streams at once, such as a change of network route.

[WebSocket protocol and limits](https://gloom.sh/datasets/docs/streaming) · [Publisher licences](https://gloom.sh/datasets/publishers?utm_source=github&utm_medium=examples)
