"""Two streams with the same subscriptions, merged, so one keeps delivering when the other drops.

Python 3.11+, websockets >= 14. Set GLOOM_DATASETS_KEY, then replace SYMBOLS, CHAINS and use().
A pair takes two places in your limits for each symbol and chain.
https://gloom.sh/datasets/docs/streaming#stay-connected
"""
import asyncio, json, os, random, time, traceback
from collections import deque
from websockets.asyncio.client import connect
from websockets.exceptions import ConnectionClosed

# Replace these three.
SYMBOLS = ["AAPL", "SPY"]
CHAINS = [{"underlying": "SPY", "expiry": "2027-12-17"}]  # whole chains only, no single contracts

def use(kind, data):
    """Your code. Keep it quick: neither stream is read while it runs.

    quote     the latest quote of a symbol
    chain     a whole option chain, its rows in data["options"]
    bar       a finished minute or a revision of one: store by symbol, interval, time and session
    bars_gap  minutes to drop and read again over REST
    error     an error message from a stream
    """
    if kind == "chain":
        data = {**data, "options": len(data["options"])}  # Print how many rows, not every row.
    print(kind, json.dumps(data), flush=True)

# The rest keeps both streams up and merges them.
copies, lead, used = {}, {}, {}  # by quote and chain: each stream's copy, the stream followed, the data used last
bars, gaps = {}, deque(maxlen=1000)  # revisions of the latest 60 minutes, and the gaps named

def deliver(kind, data):
    try:
        use(kind, data)
    except Exception:
        traceback.print_exc()

def follow(key):
    held = copies[key]
    latest = max(held, key=lambda ws: held[ws][0])
    if lead.get(key) not in held or held[latest][0] > held[lead[key]][0]:
        lead[key] = latest
    data = held[lead[key]][1]
    if data != used.get(key):
        used[key] = data
        deliver(key[0], data)

def offer(key, ws, at, data):  # Keep the latest time this stream has sent, and its last data.
    held = copies.setdefault(key, {})
    held[ws] = max(at, held.get(ws, (at,))[0]), data
    follow(key)

def switch():  # The other stream may not send a quiet item again, so take the copy it left.
    for key, held in copies.items():
        if held:
            follow(key)

def close(ws):
    for held in copies.values():
        held.pop(ws, None)
    asyncio.get_running_loop().call_later(0.5, switch)  # The other may be slightly behind.

def merge(message, ws, rows):
    kind = message["type"]
    if kind == "quotes":
        for quote in message["quotes"]:
            offer(("quote", quote["symbol"]), ws, quote["lastUpdated"] or 0, quote)
    elif kind == "options":
        for row in message["options"]:
            rows.setdefault((row["underlying"], row["expiry"]), {})[row["contractSymbol"]] = row
    elif kind == "chain_complete":
        chain = message["underlying"], message["expiry"]
        # A contract that leaves the chain stays here: then there are more rows than message["contracts"].
        copy = {**message, "options": list(rows[chain].values())}
        offer(("chain", *chain), ws, message["asOf"] or "", copy)
    elif kind == "bars":
        for bar in message["bars"]:
            minute = bars.setdefault((bar["time"], bar["interval"]), {})
            key, revision = (bar["symbol"], bar["session"]), bar.get("revision", 0)
            lost = any(start <= bar["time"] <= end and bar["symbol"] in names for names, start, end in gaps)
            if revision > minute.get(key, -1) and not lost:
                minute[key] = revision
                deliver("bar", bar)
        while len(bars) > 60:
            del bars[min(bars)]
    elif kind == "bars_gap":
        gap = frozenset(message["symbols"]), message["from"], message["to"]
        if gap not in gaps:
            gaps.append(gap)
            deliver(kind, message)
    elif kind == "error":
        deliver(kind, message)

def refused(message):  # With symbols or options, the server retries by itself.
    return message["type"] == "error" and "symbols" not in message and "options" not in message

async def subscribe(ws, again, taken):
    try:
        while True:
            again.clear()
            since = int(time.time() * 1000) - 600_000
            for at in range(0, len(SYMBOLS), 400):  # Each message's bars before the next message.
                taken.clear()
                await ws.send(json.dumps({"type": "subscribe", "symbols": SYMBOLS[at:at + 400],
                    "bars": "1min", "barsSince": since}))
                await taken.wait()
            await ws.send(json.dumps({"type": "subscribe", "options": CHAINS}))
            await again.wait()
            await asyncio.sleep(10)
    except ConnectionClosed:
        pass

async def stream(group):
    delay, moved = 1, False
    while not moved:
        ws, retry_after, sender, rows = None, 0, None, {}  # rows: this stream's own chains
        again, taken = asyncio.Event(), asyncio.Event()
        try:
            async with connect("wss://api.gloom.sh/v1/datasets/stream", max_size=None, close_timeout=1,
                    additional_headers={"Authorization": f"Bearer {os.environ['GLOOM_DATASETS_KEY']}"}) as ws:
                while True:
                    raw = await asyncio.wait_for(ws.recv(), 35)  # A healthy stream sends a heartbeat every 15 seconds.
                    try:
                        message = json.loads(raw)
                        if message["type"] == "ready":
                            delay = 1
                            sender = group.create_task(subscribe(ws, again, taken))
                        elif message["type"] == "restarting" and not moved:
                            moved = True  # Read on until the server closes this one.
                            group.create_task(stream(group))
                        elif message["type"] == "subscribed" or refused(message):
                            taken.set()
                            if message.get("code") in ("symbol_limit", "chain_limit", "unavailable", "rate_limited"):
                                again.set()
                        retry_after = message.get("retryAfter") or 0
                        merge(message, ws, rows)
                    except Exception:  # One bad message ends neither stream.
                        traceback.print_exc()
        except ConnectionClosed as closed:
            if closed.rcvd and closed.rcvd.code in (4001, 4002, 4003):
                raise SystemExit(f"The key cannot stream: {closed.rcvd.reason}")
        except Exception:
            traceback.print_exc()
        finally:
            close(ws)
            if sender:
                sender.cancel()
        if not moved:
            await asyncio.sleep(max(retry_after, delay * random.uniform(0.5, 1)))
            delay = min(delay * 2, 30)

async def main():
    async with asyncio.TaskGroup() as group:
        for _ in range(2):
            group.create_task(stream(group))

if __name__ == "__main__":
    if "GLOOM_DATASETS_KEY" not in os.environ:
        raise SystemExit("Set GLOOM_DATASETS_KEY.")
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
