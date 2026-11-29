"""Shared helpers used by multiple route modules."""

from collections.abc import AsyncGenerator
from contextlib import aclosing

from fastapi import Request
from starlette.datastructures import UploadFile

from py_ipfs_lite.exceptions import PayloadTooLargeError


async def upload_chunks(request: Request, *fields: str) -> AsyncGenerator[bytes, None]:
    """Read a raw body or the selected multipart field in chunks."""
    content_type = request.headers.get("content-type", "").split(";", 1)[0]
    if content_type.strip().lower() != "multipart/form-data":
        async for chunk in request.stream():
            yield chunk
        return
    async with request.form(max_files=1) as form:
        value = next(
            (form[field] for field in fields if field in form),
            next(iter(form.values()), None),
        )
        if isinstance(value, UploadFile):
            while chunk := await value.read(1024 * 1024):
                yield chunk
        elif isinstance(value, str):
            yield value.encode("utf-8")


async def limited_upload(
    request: Request, max_size: int, *fields: str
) -> AsyncGenerator[bytes, None]:
    size = 0
    async with aclosing(upload_chunks(request, *fields)) as chunks:
        async for chunk in chunks:
            size += len(chunk)
            if size > max_size:
                raise PayloadTooLargeError(f"upload exceeded {max_size} bytes")
            yield chunk


async def read_upload(request: Request, max_size: int, *fields: str) -> bytes:
    data = bytearray()
    async for chunk in limited_upload(request, max_size, *fields):
        data.extend(chunk)
    return bytes(data)
