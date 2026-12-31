"""Async recreate keeps a finished recreate's stream when the awaiting task is cancelled."""

import asyncio
import inspect
import threading

import pytest

import zerobus._zerobus_core as _core
from zerobus.sdk.aio import ZerobusArrowStream, ZerobusSdk, ZerobusStream
from zerobus.sdk.aio.zerobus_sdk import _RecreateCall, _RecreateHandoff
from zerobus.sdk.shared import NonRetriableException, ZerobusException


class _FakeInner:
    """Stands in for the core recreate behind the native binding.

    Like the native future, the recreate runs on when the awaiting task is
    cancelled, and it calls ``handoff.finish`` when it ends. Each gate lets the
    test stop it at one point.
    """

    def __init__(self):
        self.calls = 0
        self.new_stream = object()
        self.fail = False
        self.started = asyncio.Event()
        # Lets the core recreate return.
        self.core_done = asyncio.Event()
        self.core_done.set()
        self.finished = asyncio.Event()
        # Lets the result reach the awaiting task after finish().
        self.deliver = asyncio.Event()
        self.deliver.set()

    def _recreate(self, old_inner, handoff):
        self.calls += 1
        result = asyncio.get_running_loop().create_future()

        async def native():
            self.started.set()
            await self.core_done.wait()
            if self.fail:
                handoff.finish()
                self.finished.set()
                if not result.done():
                    result.set_exception(ZerobusException("recreate failed"))
                return
            handoff.finish(self.new_stream)
            self.finished.set()
            await self.deliver.wait()
            if not result.done():
                result.set_result(self.new_stream)

        self.result = result
        self.task = asyncio.ensure_future(native())
        return result

    def recreate_stream(self, old_inner, *, handoff=None):
        return self._recreate(old_inner, handoff)

    def recreate_arrow_stream(self, old_inner, *, handoff=None):
        return self._recreate(old_inner, handoff)


def _sdk(fake):
    sdk = ZerobusSdk(host="https://example", unity_catalog_url="https://example")
    sdk._inner = fake
    return sdk


CASES = [
    pytest.param(lambda: ZerobusStream(object()), "recreate_stream", ZerobusStream, id="stream"),
    pytest.param(lambda: ZerobusArrowStream(object()), "recreate_arrow_stream", ZerobusArrowStream, id="arrow"),
]


async def _cancel(task):
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task


@pytest.mark.parametrize("make_old, method, wrapper", CASES)
def test_cancel_after_the_core_recreate_keeps_the_new_stream(make_old, method, wrapper):
    async def scenario():
        fake = _FakeInner()
        fake.deliver.clear()
        sdk = _sdk(fake)
        old = make_old()

        task = asyncio.ensure_future(getattr(sdk, method)(old))
        await fake.finished.wait()
        await _cancel(task)

        retry = await getattr(sdk, method)(old)
        assert isinstance(retry, wrapper)
        assert retry._inner is fake.new_stream
        # The retry returned the kept stream: no second recreate, so no second replay.
        assert fake.calls == 1

    asyncio.run(scenario())


@pytest.mark.parametrize("make_old, method, wrapper", CASES)
def test_retry_after_an_early_cancel_waits_for_the_running_recreate(make_old, method, wrapper):
    async def scenario():
        fake = _FakeInner()
        fake.core_done.clear()
        sdk = _sdk(fake)
        old = make_old()

        task = asyncio.ensure_future(getattr(sdk, method)(old))
        await fake.started.wait()
        await _cancel(task)

        retry = asyncio.ensure_future(getattr(sdk, method)(old))
        for _ in range(5):
            await asyncio.sleep(0)
        # The cancelled recreate still runs, so the retry waits for it.
        assert not retry.done()

        fake.core_done.set()
        new_stream = await retry
        assert isinstance(new_stream, wrapper)
        assert new_stream._inner is fake.new_stream
        assert fake.calls == 1

    asyncio.run(scenario())


@pytest.mark.parametrize("make_old, method, wrapper", CASES)
def test_retry_after_a_failed_cancelled_recreate_calls_the_core_again(make_old, method, wrapper):
    async def scenario():
        fake = _FakeInner()
        fake.core_done.clear()
        fake.fail = True
        sdk = _sdk(fake)
        old = make_old()

        task = asyncio.ensure_future(getattr(sdk, method)(old))
        await fake.started.wait()
        await _cancel(task)

        retry = asyncio.ensure_future(getattr(sdk, method)(old))
        fake.core_done.set()
        await fake.finished.wait()
        fake.fail = False
        new_stream = await retry
        assert new_stream._inner is fake.new_stream
        # No stream was kept, so the retry recreated again.
        assert fake.calls == 2

    asyncio.run(scenario())


@pytest.mark.parametrize("make_old, method, wrapper", CASES)
def test_retry_right_after_an_early_cancel_waits_for_the_running_recreate(make_old, method, wrapper):
    async def scenario():
        fake = _FakeInner()
        fake.core_done.clear()
        sdk = _sdk(fake)
        old = make_old()

        task = asyncio.ensure_future(getattr(sdk, method)(old))
        await fake.started.wait()
        # The retry runs before the cancelled task resumes.
        task.cancel()
        asyncio.get_running_loop().call_soon(fake.core_done.set)
        new_stream = await getattr(sdk, method)(old)
        assert isinstance(new_stream, wrapper)
        assert new_stream._inner is fake.new_stream
        assert fake.calls == 1
        with pytest.raises(asyncio.CancelledError):
            await task

    asyncio.run(scenario())


@pytest.mark.parametrize("make_old, method, wrapper", CASES)
def test_retry_right_after_a_cancel_that_misses_the_result_returns_the_kept_stream(make_old, method, wrapper):
    async def scenario():
        fake = _FakeInner()
        fake.deliver.clear()
        sdk = _sdk(fake)
        old = make_old()

        task = asyncio.ensure_future(getattr(sdk, method)(old))
        await fake.finished.wait()
        # The result reaches the task's future, but the cancel lands before the task resumes.
        fake.result.set_result(fake.new_stream)
        task.cancel()
        new_stream = await getattr(sdk, method)(old)
        assert isinstance(new_stream, wrapper)
        assert new_stream._inner is fake.new_stream
        assert fake.calls == 1
        with pytest.raises(asyncio.CancelledError):
            await task
        fake.deliver.set()

    asyncio.run(scenario())


@pytest.mark.parametrize("make_old, method, wrapper", CASES)
def test_retry_before_a_finished_call_resumes_waits_for_it(make_old, method, wrapper):
    async def scenario():
        fake = _FakeInner()
        fake.deliver.clear()
        sdk = _sdk(fake)
        old = make_old()

        first = asyncio.ensure_future(getattr(sdk, method)(old))
        await fake.finished.wait()
        fake.result.set_result(fake.new_stream)
        fake.deliver.set()
        # The first call returns the stream, so the retry goes to the core, which
        # rejects a second recreate of the same source.
        await getattr(sdk, method)(old)
        assert (await first)._inner is fake.new_stream
        assert fake.calls == 2

    asyncio.run(scenario())


@pytest.mark.parametrize("make_old, method, wrapper", CASES)
def test_concurrent_recreate_raises_while_a_call_awaits(make_old, method, wrapper):
    async def scenario():
        fake = _FakeInner()
        fake.deliver.clear()
        sdk = _sdk(fake)
        old = make_old()

        first = asyncio.ensure_future(getattr(sdk, method)(old))
        # The stream is kept, but the first call has not resumed yet.
        await fake.finished.wait()

        with pytest.raises(NonRetriableException, match="already being recreated"):
            await getattr(sdk, method)(old)

        fake.deliver.set()
        new_stream = await first
        assert new_stream._inner is fake.new_stream
        assert fake.calls == 1

    asyncio.run(scenario())


@pytest.mark.parametrize("make_old, method, wrapper", CASES)
def test_finished_recreate_clears_the_handoff(make_old, method, wrapper):
    async def scenario():
        fake = _FakeInner()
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


def test_retry_waits_while_the_owner_is_between_awaits():
    async def scenario():
        handoff = _RecreateHandoff()
        # The owner's await has ended, but it has not let go of the handoff yet. A
        # retry on another thread can see this state.
        owner = _RecreateCall()
        handoff._owner = owner
        kept = object()
        handoff.finish(kept)

        def start(_handoff):
            raise AssertionError("the kept stream needs no core recreate")

        retry = asyncio.ensure_future(handoff.recreate(start))
        for _ in range(5):
            await asyncio.sleep(0)
        assert not retry.done()

        # The owner was cancelled and lets go, as recreate() does when it ends.
        with handoff._lock:
            handoff._owner = None
        owner.resumed.set_result(None)
        assert await retry is kept

    asyncio.run(scenario())


@pytest.mark.parametrize("make_old, method, wrapper", CASES)
def test_stream_gets_its_handoff_when_made(make_old, method, wrapper):
    old = make_old()
    # Made with the stream, so two first recreate calls cannot each make one.
    assert isinstance(old._recreate_handoff, _RecreateHandoff)


@pytest.mark.parametrize("method", ["recreate_stream", "recreate_arrow_stream"])
def test_native_recreate_takes_a_keyword_handoff(method):
    signature = inspect.signature(getattr(_core.aio.ZerobusSdk, method))
    handoff = signature.parameters["handoff"]
    assert handoff.kind is inspect.Parameter.KEYWORD_ONLY
    assert handoff.default is None
    assert callable(getattr(_RecreateHandoff, "finish"))


class _CrossLoopInner:
    """A native recreate that outlives the event loop that started it.

    The first call never completes on its loop; the test ends it later from
    another thread, as the core thread would. Later calls return at once.
    """

    def __init__(self):
        self.calls = 0
        self.handoff = None
        self.new_stream = object()

    def _recreate(self, old_inner, handoff):
        self.calls += 1
        future = asyncio.get_running_loop().create_future()
        if self.calls == 1:
            self.handoff = handoff
        else:
            handoff.finish(self.new_stream)
            future.set_result(self.new_stream)
        return future

    def recreate_stream(self, old_inner, *, handoff=None):
        return self._recreate(old_inner, handoff)

    def recreate_arrow_stream(self, old_inner, *, handoff=None):
        return self._recreate(old_inner, handoff)


@pytest.mark.parametrize("keep_stream", [True, False], ids=["kept", "none-kept"])
@pytest.mark.parametrize("make_old, method, wrapper", CASES)
def test_retry_on_a_new_event_loop_wakes_when_the_recreate_ends(make_old, method, wrapper, keep_stream):
    fake = _CrossLoopInner()
    sdk = _sdk(fake)
    old = make_old()

    async def first():
        # The timeout cancels the call; the native recreate keeps running.
        with pytest.raises(asyncio.TimeoutError):
            await asyncio.wait_for(getattr(sdk, method)(old), timeout=0.01)

    # The first event loop is closed when asyncio.run returns.
    asyncio.run(first())

    async def retry():
        task = asyncio.ensure_future(getattr(sdk, method)(old))
        for _ in range(5):
            await asyncio.sleep(0)
        assert not task.done()
        # End the first recreate from another thread, as the core thread would.
        ender = threading.Thread(target=fake.handoff.finish, args=(fake.new_stream if keep_stream else None,))
        ender.start()
        ender.join()
        return await asyncio.wait_for(task, timeout=5)

    new_stream = asyncio.run(retry())
    assert isinstance(new_stream, wrapper)
    assert new_stream._inner is fake.new_stream
    # A kept stream is returned with no second recreate; with none kept, the retry recreates.
    assert fake.calls == (1 if keep_stream else 2)
