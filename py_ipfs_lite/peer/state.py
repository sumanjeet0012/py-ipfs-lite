"""Peer lifecycle states."""

from enum import Enum
from typing import TYPE_CHECKING, Any

from py_ipfs_lite.exceptions import PeerNotStartedError

if TYPE_CHECKING:
    from collections import deque
    from contextlib import AsyncExitStack

    import trio
    from libp2p.crypto.keys import KeyPair
    from libp2p.discovery.bootstrap.bootstrap import BootstrapDiscovery

    from py_ipfs_lite.config import Config
    from py_ipfs_lite.connection_tracker import ConnectionStatsTracker
    from py_ipfs_lite.interfaces import (
        BlockStore,
        DagService,
        Datastore,
        Exchange,
        Host,
        Routing,
    )
    from py_ipfs_lite.peer.ipld import RWLock
    from py_ipfs_lite.pin import PinStore
    from py_ipfs_lite.reprovider import Reprovider


class PeerState(Enum):
    """Lifecycle states of a :class:`py_ipfs_lite.peer.core.Peer`."""

    STOPPED = "stopped"
    STARTING = "starting"
    RUNNING = "running"
    STOPPING = "stopping"


class _PeerState:
    """Attributes shared by the peer's capability mixins."""

    if TYPE_CHECKING:
        config: Config
        host: Host | None
        routing: Routing | None
        datastore: Datastore | None
        blockstore: BlockStore | None
        dag_service: DagService | None
        libp2p_metrics: Any
        connection_tracker: ConnectionStatsTracker | None
        pin_store: PinStore
        reprovider: Reprovider
        _host_key: KeyPair
        _listen_addrs: list[Any]
        _exchange: Exchange | None
        _gc_lock: RWLock
        _state: PeerState
        _exit_stack: AsyncExitStack
        _nursery: trio.Nursery | None
        _inflight_pings: set[Any]
        _last_ping_time: dict[Any, float]
        _last_good_peer: Any
        _ping_service: Any
        _bootstrap_discovery: BootstrapDiscovery | None
        _pubsub_subscriptions: dict[str, Any]
        _pubsub_messages: dict[str, deque[Any]]
        _topic_stats: dict[str, dict[str, int]]
        _auto_joined_topics: set[str]
        _relay_protocol: Any

    def _ensure_started(self) -> None:
        if self._state != PeerState.RUNNING:
            raise PeerNotStartedError("Peer not started. Call start() first.")
