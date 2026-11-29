import io
from collections import deque
from typing import Any

import trio
import varint
from cbor2 import CBORTag, dumps, loads
from libp2p.bitswap.cid import (
    _normalise_codec,
    cid_to_bytes,
    format_cid_for_display,
    parse_cid,
    parse_cid_codec,
)
from libp2p.bitswap.dag import decode_dag_pb

from py_ipfs_lite.peer import decode_node


async def _read_exactly(f: Any, n: int) -> bytes:
    data = bytearray()
    while len(data) < n:
        chunk = await f.read(min(n - len(data), 1024 * 1024))
        if not chunk:
            raise EOFError("Unexpected EOF")
        data.extend(chunk)
    return bytes(data)


async def _read_varint(f: Any) -> int | None:
    result = 0
    for shift in range(0, 63, 7):
        chunk = await f.read(1)
        if not chunk:
            if shift == 0:
                return None
            raise EOFError("Unexpected EOF reading varint")
        val = chunk[0]
        result |= (val & 0x7F) << shift
        if not (val & 0x80):
            return result
    raise ValueError("CAR section length varint is too long")


def get_cid_len(data: bytes) -> int:
    if len(data) >= 34 and data[0] == 0x12 and data[1] == 0x20:
        return 34

    stream = io.BytesIO(data)
    if varint.decode_stream(stream) != 1:
        raise ValueError("Unsupported CID version")
    _codec = varint.decode_stream(stream)
    _mh_code = varint.decode_stream(stream)
    mh_len = varint.decode_stream(stream)
    cid_len = stream.tell() + mh_len
    if cid_len > len(data):
        raise EOFError("Truncated CID in CAR block")
    return cid_len


async def export_car(peer: Any, cid_str: str, output_path: str) -> None:
    import os
    import tempfile

    from py_ipfs_lite.exceptions import BlockNotFoundError

    root_cid = parse_cid(cid_str)

    dir_name = os.path.dirname(output_path) or "."
    fd, temp_path = tempfile.mkstemp(dir=dir_name, prefix="car_tmp_")
    os.close(fd)

    try:
        async with await trio.open_file(temp_path, "wb") as f:
            # Header
            header_dict = {
                "version": 1,
                "roots": [CBORTag(42, b"\x00" + cid_to_bytes(root_cid))],
            }
            header_bytes = dumps(header_dict)
            await f.write(varint.encode(len(header_bytes)))
            await f.write(header_bytes)

            # Traverse
            queue = deque([cid_to_bytes(root_cid)])
            visited = set()

            while queue:
                curr_cid_bytes = queue.popleft()
                if curr_cid_bytes in visited:
                    continue
                visited.add(curr_cid_bytes)

                data = await peer.blockstore.get(curr_cid_bytes)
                if data is None:
                    data = await peer.exchange().get_block(curr_cid_bytes)
                    if data is None:
                        cid_str_missing = format_cid_for_display(
                            parse_cid(curr_cid_bytes)
                        )
                        raise BlockNotFoundError(f"Missing block: {cid_str_missing}")

                block_len = len(curr_cid_bytes) + len(data)
                await f.write(varint.encode(block_len))
                await f.write(curr_cid_bytes)
                await f.write(data)

                codec = parse_cid_codec(curr_cid_bytes)
                norm_codec = _normalise_codec(codec)

                if str(norm_codec) == "dag-pb":
                    try:
                        node_links, _ = decode_dag_pb(data)
                        for link in node_links:
                            if hasattr(link, "cid"):
                                queue.append(link.cid)
                    except Exception:
                        pass
                elif str(norm_codec) in ("dag-json", "dag-cbor", "ipld", "dag-jose"):
                    try:
                        from py_ipfs_lite.dag_utils import extract_cids

                        decoded = decode_node(data, codec)
                        for cid_bytes in extract_cids(decoded, strict_missing=False):
                            queue.append(cid_bytes)
                    except Exception:
                        pass

        os.replace(temp_path, output_path)
    finally:
        if os.path.exists(temp_path):
            os.remove(temp_path)


def _verify_block(cid_bytes: bytes, data: bytes) -> None:
    import multihash

    cid = parse_cid(cid_bytes)
    try:
        mh = multihash.decode(cid.multihash)
        if multihash.digest(data, mh.code, length=mh.length).digest != mh.digest:
            raise ValueError("hash mismatch")
    except Exception as exc:
        raise ValueError(f"Failed to verify block {cid}: {exc}") from exc


async def import_car(peer: Any, input_path: str, strict: bool = True) -> list[str]:
    from cbor2 import CBORError

    from py_ipfs_lite.dag_utils import walk_dag
    from py_ipfs_lite.exceptions import CarParseError

    roots: list[str] = []
    sections: dict[bytes, tuple[int, int]] = {}
    async with await trio.open_file(input_path, "rb") as f:

        async def get_block(cid_bytes: bytes) -> bytes | None:
            section = sections.get(cid_bytes)
            if section is None:
                return await peer.blockstore.get(cid_bytes)
            offset, size = section
            await f.seek(offset)
            return await _read_exactly(f, size)

        try:
            header_len = await _read_varint(f)
            if header_len is None:
                raise CarParseError("Missing CAR header")
            header = loads(await _read_exactly(f, header_len))
            if not isinstance(header, dict):
                raise CarParseError("Invalid CAR header")
            version = header.get("version")
            if type(version) is not int or version != 1:
                raise CarParseError(f"Unsupported CAR version: {version}")
            root_tags = header.get("roots")
            if not isinstance(root_tags, list):
                raise CarParseError("Invalid CAR roots")
            for root in root_tags:
                if (
                    not isinstance(root, CBORTag)
                    or root.tag != 42
                    or not isinstance(root.value, bytes)
                    or not root.value.startswith(b"\x00")
                ):
                    raise CarParseError("Invalid CID tag in CAR roots")
                roots.append(format_cid_for_display(parse_cid(root.value[1:])))

            # Validate the archive before storing anything. Retain only file offsets
            # so validating a large archive does not duplicate it in memory.
            while (block_len := await _read_varint(f)) is not None:
                if block_len == 0:
                    raise CarParseError("Empty CAR block section")
                offset = await f.tell()
                block = await _read_exactly(f, block_len)
                cid_len = get_cid_len(block)
                cid_bytes, data = block[:cid_len], block[cid_len:]
                _verify_block(cid_bytes, data)
                sections[cid_bytes] = (offset + cid_len, len(data))

            for root in roots:
                cid_bytes = cid_to_bytes(parse_cid(root))
                if cid_bytes not in sections and not await peer.has_block(root):
                    raise CarParseError(f"CAR file is missing root block {root}")
                if strict:
                    try:
                        async for _ in walk_dag(
                            cid_bytes, get_block, strict_missing=True
                        ):
                            pass
                    except Exception as exc:
                        raise CarParseError(
                            f"CAR file is missing blocks for DAG root {root}: {exc}"
                        ) from exc
        except (CBORError, TypeError, IndexError, EOFError, ValueError) as exc:
            raise CarParseError(f"Failed to parse CAR file: {exc}") from exc

        for cid_bytes, (offset, size) in sections.items():
            await f.seek(offset)
            data = await _read_exactly(f, size)
            _verify_block(cid_bytes, data)
            await peer.blockstore.put(cid_bytes, data)

    return roots
