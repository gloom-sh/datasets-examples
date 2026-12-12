import asyncio
import io
import json
import unittest
from contextlib import redirect_stdout, redirect_stderr
from unittest.mock import patch

from stream import Bars, utc, windows

STAMP = "2026-12-07T21:00:00.000Z"


class Recovery(unittest.IsolatedAsyncioTestCase):
    def test_equity_session_dates(self):
        sessions = list(windows(utc("2026-12-07T00:59:00Z"), utc("2026-12-07T01:00:00Z")))
        self.assertEqual([(str(d), s) for d, s in sessions],
                         [("2026-12-06", "all"), ("2026-12-07", "overnight")])

    async def test_gap(self):
        bars = Bars(["SPY"], "demo")
        stamp = utc(STAMP)
        with redirect_stderr(io.StringIO()):
            bars.gap(["SPY"], stamp, stamp)
        self.assertTrue(bars.gaps.empty())
        bars = Bars(["SPY"], "demo", True)
        row = dict(symbol="SPY", time=STAMP, session="regular")
        output = io.StringIO()
        with redirect_stdout(output), redirect_stderr(io.StringIO()):
            bars.emit(row)
            self.assertEqual(bars.subscribe()["barsSince"], STAMP)
            bars.gap(["SPY"], stamp, stamp)
            bars.gap(["SPY"], stamp, stamp)
            with patch("stream.fetch_bars", return_value=[
                row, {**row, "session": "post"}, {**row, "time": "2026-12-07T21:01:00Z"},
            ]) as fetch:
                worker = asyncio.create_task(bars.reconcile())
                await asyncio.wait_for(bars.gaps.join(), 3)
                worker.cancel()
                await asyncio.gather(worker, return_exceptions=True)
                fetch.assert_called_once()
        sessions = [json.loads(line)["session"] for line in output.getvalue().splitlines()]
        self.assertEqual(sessions, ["regular", "post"])

    async def test_handoff_resumes_from_last_bar(self):
        class FakeSocket:
            def __init__(self, messages):
                self.messages = iter(messages)
                self.closed = False
                self.subscriptions = []

            async def recv(self):
                msg = next(self.messages, None)
                if msg is None:
                    await asyncio.Event().wait()
                return json.dumps(msg)

            async def send(self, value):
                self.subscriptions.append(json.loads(value))

            async def close(self):
                self.closed = True

            async def __aenter__(self):
                return self

            async def __aexit__(self, *args):
                await self.close()

        ready = {"type": "ready"}
        ack = {"type": "subscribed"}
        frame = {"type": "bars", "bars": [dict(symbol="SPY", time=STAMP, session="regular")]}
        old = FakeSocket([ready, ack, frame, {"type": "restarting"}])
        new = FakeSocket([ready, ack, frame])
        sockets = iter([old, new])

        async def open_socket(*args, **kwargs):
            return next(sockets)

        output = io.StringIO()
        with patch("stream.connect", open_socket), redirect_stdout(output):
            task = asyncio.create_task(Bars(["SPY"], "demo").listen())
            for _ in range(100):
                await asyncio.sleep(.005)
                if old.closed and new.subscriptions:
                    break
            self.assertTrue(old.closed)
            self.assertEqual(new.subscriptions[0]["barsSince"], STAMP)
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
            self.assertTrue(new.closed)
        self.assertEqual(len(output.getvalue().splitlines()), 1)
