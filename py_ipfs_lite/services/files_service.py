"""
Add/cat operations. Handles upload buffering and download streaming so
neither FastAPI nor MCP has to.
"""

import tempfile
from collections.abc import AsyncGenerator, AsyncIterator
from dataclasses import dataclass
from pathlib import Path
from typing import cast

import trio

from py_ipfs_lite.exceptions import PayloadTooLargeError
from py_ipfs_lite.peer import Peer


@dataclass
class AddFileResult:
    name: str
    cid: str
    size: int


async def add_file_from_stream(
    peer: Peer,
    filename: str,
    chunks: AsyncIterator[bytes],
    max_size: int | None = None,
) -> AddFileResult:
    max_size = peer.config.max_upload_size if max_size is None else max_size
    size = 0
    with tempfile.TemporaryDirectory() as directory:
        path = str(Path(directory) / "upload")
        async with await trio.open_file(path, "wb") as f:
            async for chunk in chunks:
                size += len(chunk)
                if size > max_size:
                    raise PayloadTooLargeError(f"upload exceeded {max_size} bytes")
                await f.write(chunk)
        node = await peer.add_file(path)
        return AddFileResult(name=filename, cid=str(node), size=size)


async def get_file_stream(
    peer: Peer, cid_or_path: str, max_size: int | None = None
) -> AsyncGenerator[bytes, None]:
    """Fetch a file and enforce the cumulative limit before yielding each chunk."""
    max_size = peer.config.max_download_size if max_size is None else max_size
    content_iter = await peer.get_file(cid_or_path, stream=True)
    size = 0
    iterator = cast(AsyncIterator[bytes], content_iter)
    try:
        async for chunk in iterator:
            size += len(chunk)
            if size > max_size:
                raise PayloadTooLargeError(f"download exceeded {max_size} bytes")
            yield chunk
    finally:
        close = getattr(iterator, "aclose", None)
        if close is not None:
            await close()


async def get_file_bytes(
    peer: Peer, cid_or_path: str, max_size: int | None = None
) -> bytes:
    """Buffered fetch — used by adapters (like MCP) that need one blob."""
    buf = bytearray()
    async for chunk in get_file_stream(peer, cid_or_path, max_size):
        buf.extend(chunk)
    return bytes(buf)
