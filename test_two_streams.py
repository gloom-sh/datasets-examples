import asyncio
import importlib
import io
import json
import os
import selectors
import time
import unittest
from contextlib import redirect_stderr
from unittest.mock import patch

from websockets.exceptions import ConnectionClosedError
from websockets.frames import Close

import two_streams


class Clock(selectors.DefaultSelector):
    """Waiting for a timer moves the clock there instead of taking the time."""

    now = 0.0

    def select(self, timeout=None):
        events = super().select(0)
        if not events and timeout:
            self.now += timeout
        return events


class Loop(asyncio.SelectorEventLoop):
    def __init__(self):
        self.clock = Clock()
        super().__init__(self.clock)

    def time(self):
        return self.clock.now


class FakeStream:
    """One connection: it greets, acknowledges each subscribe and sends a heartbeat every 15 seconds."""

    def __init__(self, greeting):
        self.opened = asyncio.get_running_loop().time()
        self.frames = asyncio.Queue()
        self.sent = []
        self.silent = False
        self.say(*greeting)

    def say(self, *messages):
        for message in messages:
            self.frames.put_nowait(message)

    def end(self, code=None, reason=""):
        """Close with a code, or without one: a cut with no close frame."""
        frame = Close(code, reason) if code else None
        self.frames.put_nowait(ConnectionClosedError(frame, None))

    async def recv(self):
        try:
            message = await asyncio.wait_for(self.frames.get(), 15)
        except TimeoutError:
            if self.silent:
                await asyncio.Event().wait()
            message = {"type": "heartbeat"}
        if isinstance(message, Exception):
            raise message
        return json.dumps(message)

    async def send(self, value):
        self.sent.append(json.loads(value))
        if not self.silent:
            self.say({"type": "subscribed"})

    async def __aenter__(self):
        return self

    async def __aexit__(self, *args):
        pass


class FakeServer:
    def __init__(self):
        self.streams = []
        self.refusals = []

    def connect(self, url, **kwargs):
        greeting = [{"type": "ready"}]
        if self.refusals:
            greeting = [self.refusals.pop(0)]
        stream = FakeStream(greeting)
        if greeting[0]["type"] == "error":
            stream.end(4029, greeting[0]["code"])
        self.streams.append(stream)
        return stream


async def pause(seconds=0.1):
    await asyncio.sleep(seconds)


def quote(price, at):
    return {"type": "quotes", "quotes": [{"symbol": "SPY", "price": price, "lastUpdated": at}]}


def chain(bid, as_of):
    expiry = {"underlying": "SPY", "expiry": "2027-12-17"}
    row = {**expiry, "contractSymbol": "SPY271217C00700000", "bid": bid}
    return ({"type": "options", "options": [row]},
            {"type": "chain_complete", **expiry, "contracts": 1, "asOf": as_of})


def bar(minute, symbol="SPY", **extra):
    return {"symbol": symbol, "interval": "1min", "time": f"2026-12-07T14:{minute:02}:00.000Z",
            "session": "regular", **extra}


def bars(*rows):
    return {"type": "bars", "bars": list(rows)}


class TwoStreams(unittest.TestCase):
    def play(self, story):
        """Run the client against a fake server while `story` plays it. Returns what it printed as errors."""
        client_module = importlib.reload(two_streams)  # Fresh merge state.
        got = []
        client_module.use = lambda kind, data: got.append((kind, data))
        server = FakeServer()

        async def run():
            client = asyncio.create_task(client_module.main())
            try:
                await pause()
                self.assertEqual(len(server.streams), 2)
                await story(server, got)
            finally:
                client.cancel()
                await asyncio.gather(client, return_exceptions=True)

        errors = io.StringIO()
        with patch.object(client_module, "connect", server.connect), redirect_stderr(errors), \
                patch.dict(os.environ, {"GLOOM_DATASETS_KEY": "test"}), \
                asyncio.Runner(loop_factory=Loop) as runner:
            runner.run(run())
        return errors.getvalue()

    def prices(self, got):
        return [data["price"] for kind, data in got if kind == "quote"]

    def bids(self, got):
        return [data["options"][0]["bid"] for kind, data in got if kind == "chain"]

    def assert_subscribed(self, stream):
        symbols, options = stream.sent
        since = symbols.pop("barsSince")
        self.assertAlmostEqual(since, time.time() * 1000 - 600_000, delta=5_000)
        self.assertEqual(symbols, {"type": "subscribe", "symbols": two_streams.SYMBOLS, "bars": "1min"})
        self.assertEqual(options, {"type": "subscribe", "options": two_streams.CHAINS})

    def test_stream_cut_without_a_close(self):
        async def story(server, got):
            first, second = server.streams
            first.say(quote(10, 5), *chain(1.0, "T5"))
            await pause()
            second.say(quote(11, 5), *chain(1.1, "T5"))  # No later: the first is still followed.
            await pause()
            self.assertEqual((self.prices(got), self.bids(got)), ([10], [1.0]))
            first.end()
            await pause(0.4)
            self.assertEqual(self.prices(got), [10])  # The other may be slightly behind.
            await pause(0.2)
            self.assertEqual((self.prices(got), self.bids(got)), ([10, 11], [1.0, 1.1]))
            second.say(quote(12, 4))  # Followed now, whatever its time.
            await pause(1)
            self.assertEqual(self.prices(got), [10, 11, 12])
            self.assertEqual(len(server.streams), 3)
            self.assert_subscribed(server.streams[2])

        self.assertEqual(self.play(story), "")

    def test_stream_that_falls_silent(self):
        async def story(server, got):
            first, second = server.streams
            first.say(quote(10, None))
            await pause()
            second.say(quote(11, None))  # No time: only a change of stream can show it.
            first.silent = True
            await pause(34)
            self.assertEqual((len(server.streams), self.prices(got)), (2, [10]))
            await pause(3)
            self.assertEqual((len(server.streams), self.prices(got)), (3, [10, 11]))
            self.assert_subscribed(server.streams[2])

        self.assertIn("TimeoutError", self.play(story))

    def test_both_streams_lost_together(self):
        async def story(server, got):
            first, second = server.streams
            first.say(quote(10, 5))
            second.say(quote(10, 5))
            await pause()
            first.end()
            second.end()
            await pause(2)
            self.assertEqual((len(server.streams), self.prices(got)), (4, [10]))
            third, fourth = server.streams[2:]
            third.say(quote(9, 4))  # Older than the value held, and the best there is.
            await pause()
            self.assertEqual(self.prices(got), [10, 9])
            fourth.say(quote(12, 6))
            await pause()
            self.assertEqual(self.prices(got), [10, 9, 12])

        self.assertEqual(self.play(story), "")

    def test_replacement_refused_until_retry_after(self):
        refusal = {"type": "error", "code": "rate_limited", "message": "All stream slots are taken",
                   "retryAfter": 20}

        async def story(server, got):
            first, second = server.streams
            server.refusals.append(refusal)
            first.end()
            await pause(2)
            self.assertEqual(len(server.streams), 3)
            refused = server.streams[2]
            second.say(quote(11, 6))  # The other stream carries on.
            await pause(17)
            self.assertEqual((len(server.streams), self.prices(got)), (3, [11]))
            await pause(refused.opened + 21 - asyncio.get_running_loop().time())
            self.assertEqual(len(server.streams), 4)
            self.assert_subscribed(server.streams[3])
            self.assertIn(("error", refusal), got)

        self.assertEqual(self.play(story), "")

    def test_planned_restart(self):
        async def story(server, got):
            old = server.streams[0]
            old.say({"type": "restarting", "closeAt": 0})
            await pause(0.01)
            self.assertEqual(len(server.streams), 3)  # At once, while the old one is open.
            self.assert_subscribed(server.streams[2])
            old.say(quote(10, 5))
            await pause()
            self.assertEqual(self.prices(got), [10])  # The old one is still read.
            old.end(1012, "Server restarting")
            await pause(60)
            self.assertEqual(len(server.streams), 3)  # And is not opened again.

        self.assertEqual(self.play(story), "")

    def test_bars_by_revision_and_outside_gaps(self):
        gap = {"type": "bars_gap", "symbols": ["SPY"], "from": bar(31)["time"], "to": bar(32)["time"]}

        def shown(got):
            return [(data["symbol"], data["time"][14:16], data.get("revision", 0))
                    for kind, data in got if kind == "bar"]

        async def story(server, got):
            first, second = server.streams
            first.say(bars(bar(30)))
            second.say(bars(bar(30)))
            await pause()
            second.say(bars(bar(30, revision=1)))
            await pause()
            first.say(bars(bar(30, revision=1)), bars(bar(30)))
            await pause()
            self.assertEqual(shown(got), [("SPY", "30", 0), ("SPY", "30", 1)])
            first.say(gap)
            await pause()
            second.say(bars(bar(31), bar(32, revision=1), bar(33), bar(31, "AAPL")), gap)
            await pause()
            self.assertEqual(shown(got)[2:], [("SPY", "33", 0), ("AAPL", "31", 0)])
            self.assertEqual([data for kind, data in got if kind == "bars_gap"], [gap])

        self.assertEqual(self.play(story), "")


if __name__ == "__main__":
    unittest.main()
