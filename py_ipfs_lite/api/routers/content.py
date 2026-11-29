"""Content (add / cat / ls) routes for the py-ipfs-lite HTTP API."""

import tempfile
from collections.abc import AsyncGenerator
from contextlib import aclosing
from typing import Any

import trio
from fastapi import APIRouter, File, HTTPException, Query, Request, UploadFile
from fastapi.responses import JSONResponse, StreamingResponse
from starlette.background import BackgroundTask

from py_ipfs_lite.exceptions import BlockNotFoundError, InvalidCidError
from py_ipfs_lite.peer import Peer
from py_ipfs_lite.services import block_service

router = APIRouter()


@router.post("/api/v0/add")
async def add_file(request: Request, file: UploadFile = File(...)) -> Any:
    """Add a file to the node."""
    peer: Peer = request.app.state.peer

    if not hasattr(file, "read"):
        raise HTTPException(status_code=400, detail="Missing or invalid file")

    chunk_size = 1024 * 1024  # 1 MB chunks

    async def chunks() -> AsyncGenerator[bytes, None]:
        while True:
            data = await file.read(chunk_size)
            if not data:
                break
            yield data

    from py_ipfs_lite.services import files_service

    result = await files_service.add_file_from_stream(
        peer, getattr(file, "filename", "unknown") or "unknown", chunks()
    )

    return JSONResponse(
        content={"Name": result.name, "Hash": result.cid, "Size": str(result.size)}
    )


@router.post("/api/v0/cat")
@router.get("/api/v0/cat")
async def cat_file(
    request: Request,
    arg: str = Query(..., description="The path to the IPFS object(s) to be outputted"),
) -> Any:
    """Fetch a file by its CID."""
    peer: Peer = request.app.state.peer

    from py_ipfs_lite.services import files_service

    # Check the entire file before committing the HTTP status. The temporary
    # file keeps the memory cost bounded even when UnixFS has many blocks.
    output = trio.wrap_file(tempfile.TemporaryFile())
    try:
        async with aclosing(files_service.get_file_stream(peer, arg)) as stream:
            try:
                async for chunk in stream:
                    await output.write(chunk)
            except trio.TooSlowError as exc:
                raise BlockNotFoundError(f"Block not found: {arg}") from exc
            except ValueError as exc:
                raise InvalidCidError(f"Invalid CID: {arg}") from exc
        size = await output.tell()
        await output.seek(0)
    except BaseException:
        with trio.CancelScope(shield=True):
            await output.aclose()
        raise

    async def chunks() -> AsyncGenerator[bytes, None]:
        async with output:
            while data := await output.read(1024 * 1024):
                yield data

    return StreamingResponse(
        chunks(),
        media_type="application/octet-stream",
        headers={"Content-Length": str(size)},
        background=BackgroundTask(output.aclose),
    )


@router.post("/api/v0/ls")
@router.get("/api/v0/ls")
async def ls_unixfs(
    request: Request,
    arg: str = Query(..., description="CID of a unixfs directory"),
) -> Any:
    """List the entries of a unixfs directory (dag-pb)."""
    from libp2p.bitswap.dag_pb import decode_dag_pb

    data = await block_service.get_block(request.app.state.peer, arg, timeout=90.0)
    try:
        links, unixfs = decode_dag_pb(data)
    except Exception as e:
        raise HTTPException(status_code=400, detail=f"Not a dag-pb node: {e}") from e

    if unixfs is None or unixfs.type != "directory":
        raise HTTPException(status_code=400, detail="Node is not a unixfs directory")

    entries = []
    for link in sorted(links, key=lambda link: link.name):
        cid_str = None
        try:
            from libp2p.bitswap.cid import parse_cid as _pc

            cid_str = str(_pc(link.cid))
        except Exception:
            continue
        entries.append(
            {
                "Name": link.name,
                "Hash": cid_str,
                "Size": link.size,
            }
        )
    return JSONResponse(
        content={
            "Objects": [
                {"Hash": arg, "Links": entries},
            ]
        }
    )
