"""IPLD DAG & CAR routes for the py-ipfs-lite HTTP API."""

import json
import tempfile
from contextlib import aclosing
from pathlib import Path
from typing import Any

import cbor2
import trio
from fastapi import APIRouter, HTTPException, Query, Request
from fastapi.responses import JSONResponse, Response

from py_ipfs_lite.api.routers._shared import limited_upload, read_upload
from py_ipfs_lite.exceptions import BlockNotFoundError, InvalidCidError
from py_ipfs_lite.peer import Peer
from py_ipfs_lite.services import block_service

router = APIRouter()


@router.post("/api/v0/dag/put")
async def dag_put(
    request: Request,
    store_codec: str = Query("dag-json", alias="store-codec"),
    format: str | None = Query(None),
    input_enc: str | None = Query(None, alias="input-enc"),
    input_codec: str | None = Query(None, alias="input-codec"),
) -> Any:
    """Store a generic DAG node."""
    peer: Peer = request.app.state.peer
    codec = format if format else store_codec
    encoding = input_codec or input_enc

    body = await read_upload(request, peer.config.max_upload_size, "file", "data")
    try:
        if encoding in ("cbor", "dag-cbor"):
            node_data = cbor2.loads(body)
        elif encoding == "raw":
            node_data = body
        elif encoding in ("json", "dag-json"):
            node_data = json.loads(body)
        elif encoding is None:
            try:
                node_data = json.loads(body)
            except (ValueError, UnicodeDecodeError):
                if codec not in ("dag-cbor", "cbor"):
                    raise
                node_data = cbor2.loads(body)
        else:
            raise ValueError(f"Unsupported DAG input encoding: {encoding}")

        from py_ipfs_lite.services import dag_service

        result = await dag_service.put_node(peer, node_data, codec=codec)
        return JSONResponse(content={"Cid": {"/": result.cid}})
    except (ValueError, cbor2.CBORDecodeError, RecursionError, TypeError) as exc:
        raise HTTPException(status_code=400, detail=f"Invalid DAG data: {exc}") from exc


@router.post("/api/v0/dag/get")
@router.get("/api/v0/dag/get")
async def dag_get(
    request: Request, arg: str = Query(..., description="The object to get")
) -> Any:
    """Retrieve a generic DAG node."""
    peer: Peer = request.app.state.peer
    from py_ipfs_lite.services import dag_encoding, dag_service

    try:
        result = await dag_service.get_node(peer, arg)
    except BlockNotFoundError:
        raise HTTPException(status_code=404, detail=f"Block not found: {arg}")
    except (InvalidCidError, ValueError):
        raise HTTPException(status_code=400, detail=f"Invalid CID: {arg}")
    except trio.TooSlowError:
        # Network fetch for a block that exists nowhere expired.
        raise HTTPException(status_code=404, detail=f"Block not found: {arg}")

    accept = request.headers.get("accept", "")
    if result.cid_codec in ("dag-cbor", "cbor") and "application/cbor" in accept:
        return Response(
            content=cbor2.dumps(result.node_data), media_type="application/cbor"
        )

    if result.cid_codec == "raw":
        return Response(content=result.node_data, media_type="application/octet-stream")

    encoded = json.dumps(result.node_data, cls=dag_encoding.DAGJSONEncoder)
    return Response(content=encoded, media_type="application/json")


@router.post("/api/v0/dag/export")
@router.get("/api/v0/dag/export")
async def dag_export(
    request: Request,
    arg: str = Query(..., description="Root CID of the DAG to export as CAR"),
) -> Response:
    """Export the DAG rooted at *arg* as a CARv1 file."""
    import os

    from fastapi.responses import FileResponse
    from starlette.background import BackgroundTask

    peer: Peer = request.app.state.peer
    fd, path = tempfile.mkstemp(suffix=".car", prefix="py-ipfs-lite-export-")
    os.close(fd)
    try:
        await peer.export_car(arg, path)
    except BaseException:
        os.unlink(path)
        raise
    return FileResponse(
        path,
        media_type="application/vnd.ipld.car",
        filename=f"{arg}.car",
        background=BackgroundTask(os.unlink, path),
    )


@router.post("/api/v0/dag/import")
async def dag_import(request: Request) -> Any:
    """Import a CAR file into the blockstore. Returns the root CIDs found."""
    peer: Peer = request.app.state.peer
    with tempfile.TemporaryDirectory(prefix="py-ipfs-lite-import-") as directory:
        path = str(Path(directory) / "import.car")
        async with await trio.open_file(path, "wb") as f:
            async with aclosing(
                limited_upload(request, peer.config.max_upload_size, "file")
            ) as chunks:
                async for chunk in chunks:
                    await f.write(chunk)
            if not await f.tell():
                raise HTTPException(status_code=400, detail="Empty CAR payload")
        roots = await peer.import_car(path)
    return JSONResponse(content={"Roots": [{"Hash": r} for r in roots]})


@router.post("/api/v0/refs")
@router.get("/api/v0/refs")
async def refs_local_object(
    request: Request,
    arg: str = Query(..., description="CID whose direct children should be listed"),
    recursive: bool = Query(False, description="Walk the whole DAG"),
) -> Any:
    """List references (child links) of a local DAG node."""
    from libp2p.bitswap.cid import (
        cid_to_bytes,
        format_cid_for_display,
        parse_cid,
        parse_cid_codec,
    )
    from libp2p.bitswap.dag import decode_dag_pb

    from py_ipfs_lite.dag_utils import extract_cids
    from py_ipfs_lite.peer import decode_node

    try:
        root = format_cid_for_display(parse_cid(arg))
    except ValueError as exc:
        raise InvalidCidError(f"Invalid CID: {arg}") from exc

    pending = [root]
    visited = set()
    returned: set[str] = set()
    refs: list[dict[str, Any]] = []
    while pending:
        cid = pending.pop()
        if cid in visited:
            continue
        visited.add(cid)
        data = await block_service.get_block(request.app.state.peer, cid, timeout=90.0)
        codec = parse_cid_codec(cid_to_bytes(parse_cid(cid)))
        children: list[str] = []
        if codec == "dag-pb":
            links, _ = decode_dag_pb(data)
            for link in links:
                child = format_cid_for_display(parse_cid(link.cid))
                children.append(child)
                refs.append({"Ref": child, "Name": link.name, "Size": link.size})
                returned.add(child)
        elif codec in ("dag-json", "dag-cbor", "cbor"):
            for raw_cid in extract_cids(decode_node(data, codec)):
                child = format_cid_for_display(parse_cid(raw_cid))
                children.append(child)
                if child not in returned:
                    refs.append({"Ref": child})
                    returned.add(child)
        if recursive:
            pending.extend(reversed(children))

    return JSONResponse(content={"Refs": refs})
