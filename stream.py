"""US equity minute bars. Python 3.11+, websockets >= 14."""
import argparse
import asyncio
import json
import os
import random
import sys
import time
from collections import OrderedDict
from datetime import datetime, timedelta, timezone
from urllib.parse import urlencode
from urllib.request import Request, urlopen
from zoneinfo import ZoneInfo

from websockets.asyncio.client import connect
from websockets.exceptions import ConnectionClosed, InvalidHandshake

API = "https://api.gloom.sh/v1"
STREAM = "wss://api.gloom.sh/v1/datasets/stream"
NY = ZoneInfo("America/New_York")


def notice(**fields):
    print(json.dumps(fields), file=sys.stderr, flush=True)


def utc(value):
    return datetime.fromisoformat(value).astimezone(timezone.utc)


def minute(value):
    return value.isoformat(timespec="milliseconds").replace("+00:00", "Z")


def windows(start, end):
    """Stream timestamps are UTC. Overnight bars use the following trading date."""
    cursor = start
    seen = set()
    while cursor <= end:
        local = cursor.astimezone(NY)
        day = local.date() + timedelta(days=int(local.hour >= 20))
        session = "all" if 4 <= local.hour < 20 else "overnight"
        if (day, session) not in seen:
            seen.add((day, session))
            yield day, session
        cursor += timedelta(minutes=1)


def fetch_bars(key, symbol, day, session):
    params = urlencode(dict(symbols=symbol, interval="1min", session=session,
                            **{"from": day, "to": day}))
    req = Request(API + "/market/bars?" + params, headers={"Authorization": "Bearer " + key})
    with urlopen(req, timeout=15) as response:
        payload = json.load(response)
    if payload["meta"].get("next"):
        raise ValueError("incomplete page")
    return payload["data"]


class Bars:
    def __init__(self, symbols, key, repair=False):
        self.symbols = symbols
        self.key = key
        self.repair = repair
        self.last = None
        self.seen = OrderedDict()
        self.gaps = asyncio.Queue(maxsize=32)
        self.recent = OrderedDict()
        self.retry_after = 0

    def subscribe(self):
        message = {"type": "subscribe", "symbols": self.symbols, "bars": "1min"}
        if self.last:
            message["barsSince"] = minute(self.last)
        return message

    def emit(self, bar, replay=False):
        stamp = utc(bar["time"])
        identity = bar["symbol"], stamp, bar["session"]
        if identity in self.seen:
            return False
        print(json.dumps(bar), flush=True)
        self.seen[identity] = True
        if len(self.seen) > 50000:
            self.seen.popitem(last=False)
        if not replay:
            self.last = max(self.last or stamp, stamp)
        return True

    def gap(self, symbols, start, end):
        identity = tuple(sorted(set(symbols) & set(self.symbols))), start, end
        if identity in self.recent or not identity[0] or end < start:
            return
        self.recent[identity] = True
        if len(self.recent) > 100:
            self.recent.popitem(last=False)
        if not self.repair or end - start > timedelta(days=1) or self.gaps.full():
            notice(event="unrepaired", symbols=identity[0], start=minute(start), end=minute(end))
            return
        self.gaps.put_nowait(identity)

    async def reconcile(self):
        while True:
            symbols, start, end = await self.gaps.get()
            # Allow the most recent minute to finalize before reading REST.
            await asyncio.sleep(max(0, end.timestamp() + 70 - time.time()))
            for day, session in windows(start, end):
                for symbol in symbols:
                    try:
                        rows = await asyncio.to_thread(fetch_bars, self.key, symbol, day, session)
                        added = 0
                        partial = False
                        for row in rows:
                            if start <= utc(row["time"]) <= end:
                                if row.get("partial"):
                                    partial = True
                                    continue
                                added += self.emit({**row, "symbol": symbol, "final": True,
                                                    "interval": "1min"}, replay=True)
                        notice(event="repair_checked", symbol=symbol, session=session,
                               start=minute(start), end=minute(end), added=added, partial=partial)
                    except (OSError, KeyError, TypeError, ValueError) as exc:
                        notice(event="repair_failed", symbol=symbol, session=session,
                               start=minute(start), end=minute(end), reason=type(exc).__name__)
                    await asyncio.sleep(0.5)
            self.gaps.task_done()

    async def receive(self, ws, retiring=False):
        msg = json.loads(await asyncio.wait_for(ws.recv(), timeout=40))
        kind = msg["type"]
        if kind == "ready" and not retiring:
            await ws.send(json.dumps(self.subscribe()))
        elif kind == "bars":
            for bar in msg["bars"]:
                self.emit(bar)
        elif kind == "bars_gap":
            self.gap(msg["symbols"], utc(msg["from"]), utc(msg["to"]))
        elif kind == "error":
            notice(event="stream_error", code=msg["code"], rejected=msg.get("rejected"))
            if not retiring:
                self.retry_after = max(self.retry_after, msg.get("retryAfter") or 0)
                if msg["code"] in ("symbol_limit", "symbol_invalid", "invalid_message"):
                    raise SystemExit("Check the symbol list and account limits.")
        return kind

    async def drain(self, ws):
        try:
            async with ws:
                while True:
                    await self.receive(ws, retiring=True)
        except (ConnectionClosed, TimeoutError):
            pass

    async def listen(self):
        retiring = None
        failures = 0
        disconnected = None
        worker = asyncio.create_task(self.reconcile())
        try:
            while True:
                ws = None
                self.retry_after = 0
                connected = time.monotonic()
                delay = None
                try:
                    ws = await connect(STREAM, additional_headers={"Authorization": "Bearer " + self.key},
                                       open_timeout=10, close_timeout=3)
                    while True:
                        kind = await self.receive(ws)
                        if kind == "subscribed":
                            if retiring:
                                retiring.cancel()
                                await asyncio.gather(retiring, return_exceptions=True)
                                retiring = None
                            if disconnected:
                                # Re-read the interruption if it exceeds the ten-bar buffer.
                                end = datetime.now(timezone.utc).replace(second=0, microsecond=0) - timedelta(minutes=1)
                                if end - disconnected >= timedelta(minutes=9):
                                    self.gap(self.symbols, disconnected, end)
                                disconnected = None
                        if kind == "restarting":
                            if retiring:
                                retiring.cancel()
                                await asyncio.gather(retiring, return_exceptions=True)
                            retiring = asyncio.create_task(self.drain(ws))
                            ws = None
                            delay = 0
                            break
                except ConnectionClosed as exc:
                    code = exc.rcvd.code if exc.rcvd else None
                    if code in (4001, 4002, 4003, 1009):
                        raise SystemExit(f"Streaming stopped, check close code {code}.") from None
                    if code == 1012:
                        delay = 0
                    notice(event="closed", code=code)
                except (InvalidHandshake, OSError, TimeoutError) as exc:
                    response = getattr(exc, "response", None)
                    if getattr(response, "status_code", None) in (401, 403):
                        raise SystemExit("Check your key and streaming access.") from None
                    notice(event="disconnected", reason=type(exc).__name__)
                finally:
                    if ws:
                        await ws.close()
                if disconnected is None:
                    disconnected = datetime.now(timezone.utc).replace(second=0, microsecond=0)
                if time.monotonic() - connected > 60:
                    failures = 0
                if delay is None:
                    delay = min(60, 2 ** failures) + random.random()
                    failures = min(failures + 1, 6)
                await asyncio.sleep(max(delay, self.retry_after))
        finally:
            tasks = [worker] + ([retiring] if retiring else [])
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("symbols", nargs="+")
    parser.add_argument("--repair", action="store_true", help="Spend REST credits to check missing bars")
    args = parser.parse_args()
    symbols = list(dict.fromkeys(s.upper() for s in args.symbols))
    if len(symbols) > 1000:
        parser.error("Use at most 1,000 subscriptions per message")
    try:
        asyncio.run(Bars(symbols, os.environ["GLOOM_DATASETS_KEY"], args.repair).listen())
    except KeyboardInterrupt:
        pass
