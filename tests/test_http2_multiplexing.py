import typing

import anyio
import h2.settings
import hpack
import hyperframe.frame
import pytest

import httpcore


@pytest.mark.anyio
async def test_http2_request_body_can_use_another_stream():
    # The server permits multiplexing, and the upload's body producer
    # requires a second request to complete before producing any bytes.
    encoder = hpack.Encoder()
    frames = [
        hyperframe.frame.SettingsFrame(
            settings={h2.settings.SettingCodes.MAX_CONCURRENT_STREAMS: 10}
        ).serialize()
    ]
    for stream_id in (1, 5, 3):
        frames.append(
            hyperframe.frame.HeadersFrame(
                stream_id=stream_id,
                data=encoder.encode([(b":status", b"200")]),
                flags=["END_HEADERS", "END_STREAM"],
            ).serialize()
        )

    origin = httpcore.Origin(b"https", b"example.com", 443)
    stream = httpcore.AsyncMockStream(frames)
    async with httpcore.AsyncHTTP2Connection(origin, stream) as conn:
        warmup = await conn.request("GET", "https://example.com/warm")
        assert warmup.status == 200

        async def body() -> typing.AsyncIterator[bytes]:
            nested = await conn.request("GET", "https://example.com/nested")
            assert nested.status == 200
            yield b"body"

        with anyio.fail_after(2):
            response = await conn.request(
                "POST", "https://example.com/upload", content=body()
            )
        assert response.status == 200


@pytest.mark.anyio
async def test_http2_cancelled_before_stream_allocation_releases_permit(monkeypatch):
    encoder = hpack.Encoder()
    frames = [
        hyperframe.frame.SettingsFrame(
            settings={h2.settings.SettingCodes.MAX_CONCURRENT_STREAMS: 1}
        ).serialize()
    ]
    for stream_id in (1, 3):
        frames.append(
            hyperframe.frame.HeadersFrame(
                stream_id=stream_id,
                data=encoder.encode([(b":status", b"200")]),
                flags=["END_HEADERS", "END_STREAM"],
            ).serialize()
        )

    origin = httpcore.Origin(b"https", b"example.com", 443)
    stream = httpcore.AsyncMockStream(frames)
    async with httpcore.AsyncHTTP2Connection(origin, stream) as conn:
        assert (await conn.request("GET", "https://example.com/warm")).status == 200
        permit_acquired = anyio.Event()
        original_acquire = conn._max_streams_semaphore.acquire

        async def acquire() -> None:
            await original_acquire()
            permit_acquired.set()

        monkeypatch.setattr(conn._max_streams_semaphore, "acquire", acquire)

        async def send_request(task_status=anyio.TASK_STATUS_IGNORED):
            with anyio.CancelScope() as scope:
                task_status.started(scope)
                await conn.request("GET", "https://example.com/cancelled")
            assert scope.cancelled_caught

        async with conn._send_lock:
            async with anyio.create_task_group() as task_group:
                scope = await task_group.start(send_request)
                await permit_acquired.wait()
                scope.cancel()

        # The cancelled request must release its permit before another
        # request can allocate a stream.
        with anyio.fail_after(2):
            assert (
                await conn.request("GET", "https://example.com/after")
            ).status == 200
