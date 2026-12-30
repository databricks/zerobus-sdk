"""Async recreate keeps a finished recreate's stream when the awaiting task is cancelled."""

import asyncio

import pytest

from zerobus.sdk.aio import ZerobusArrowStream, ZerobusSdk, ZerobusStream


class _FakeInner:
    """Stands in for the core: `put` happens as the core recreate returns."""

    def __init__(self, deliver):
        # deliver=False keeps the result from reaching the caller, like a cancel
        # that lands after the core recreate finished.
        self.deliver = deliver
        self.calls = 0
        self.handed_over = asyncio.Event()
        self.new_stream = object()

    async def _recreate(self, old_inner, handoff):
        self.calls += 1
        handoff.put(self.new_stream)
        self.handed_over.set()
        if not self.deliver:
            await asyncio.Event().wait()
        return self.new_stream

    async def recreate_stream(self, old_inner, handoff=None):
        return await self._recreate(old_inner, handoff)

    async def recreate_arrow_stream(self, old_inner, handoff=None):
        return await self._recreate(old_inner, handoff)


def _sdk(fake):
    sdk = ZerobusSdk(host="https://example", unity_catalog_url="https://example")
    sdk._inner = fake
    return sdk


CASES = [
    pytest.param(lambda: ZerobusStream(object()), "recreate_stream", ZerobusStream, id="stream"),
    pytest.param(lambda: ZerobusArrowStream(object()), "recreate_arrow_stream", ZerobusArrowStream, id="arrow"),
]


@pytest.mark.parametrize("make_old, method, wrapper", CASES)
def test_cancel_after_the_core_recreate_keeps_the_new_stream(make_old, method, wrapper):
    async def scenario():
        fake = _FakeInner(deliver=False)
        sdk = _sdk(fake)
        old = make_old()

        task = asyncio.ensure_future(getattr(sdk, method)(old))
        await fake.handed_over.wait()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

        fake.deliver = True
        retry = await getattr(sdk, method)(old)
        assert isinstance(retry, wrapper)
        assert retry._inner is fake.new_stream
        # The retry returned the kept stream: no second recreate, so no second replay.
        assert fake.calls == 1

    asyncio.run(scenario())


@pytest.mark.parametrize("make_old, method, wrapper", CASES)
def test_finished_recreate_clears_the_handoff(make_old, method, wrapper):
    async def scenario():
        fake = _FakeInner(deliver=True)
        sdk = _sdk(fake)
        old = make_old()

        first = await getattr(sdk, method)(old)
        assert isinstance(first, wrapper)
        assert first._inner is fake.new_stream

        # The caller got the stream, so a later recreate goes to the core again,
        # which reports that the source was already recreated.
        await getattr(sdk, method)(old)
        assert fake.calls == 2

    asyncio.run(scenario())
