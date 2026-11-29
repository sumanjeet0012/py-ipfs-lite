from dataclasses import dataclass

import trio

from py_ipfs_lite.exceptions import BlockNotFoundError, InvalidCidError
from py_ipfs_lite.peer import Peer, cid_to_bytes, parse_cid


@dataclass
class BlockStat:
    key: str
    size: int


async def stat_block(peer: Peer, cid_str: str) -> BlockStat:
    from py_ipfs_lite.exceptions import PeerNotStartedError

    if not peer.blockstore:
        raise PeerNotStartedError("Blockstore is not initialized")
    try:
        cid = parse_cid(cid_str)
    except ValueError as e:
        raise InvalidCidError(str(e)) from e

    data = await peer.blockstore.get(cid_to_bytes(cid))
    if data is None:
        raise BlockNotFoundError(cid_str)
    return BlockStat(key=cid_str, size=len(data))


async def remove_block(peer: Peer, cid_str: str) -> None:
    try:
        await peer.remove_node(cid_str)
    except ValueError as exc:
        raise InvalidCidError(str(exc)) from exc


async def get_block(peer: Peer, cid_str: str, timeout: float | None = None) -> bytes:
    """Read a local block or fetch and cache it through Bitswap."""
    try:
        return await peer.fetch_block(cid_str, timeout=timeout)
    except trio.TooSlowError as exc:
        raise BlockNotFoundError(f"Block not found: {cid_str}") from exc
    except ValueError as exc:
        raise InvalidCidError(f"Invalid CID: {cid_str}") from exc


async def put_block(peer: Peer, data: bytes) -> str:
    return str(await peer.add_node(data, codec="raw"))
