import pytest
from libp2p.relay.circuit_v2.protocol import PROTOCOL_ID, STOP_PROTOCOL_ID

from py_ipfs_lite.config import Config
from py_ipfs_lite.parser import get_parser
from py_ipfs_lite.peer import Peer


def test_relay_config_defaults_and_env(monkeypatch: pytest.MonkeyPatch) -> None:
    cfg = Config()
    assert cfg.enable_relay is False
    assert cfg.relay_duration == 3600
    assert cfg.relay_data_limit == 104857600
    assert cfg.relay_max_circuit_conns == 64
    assert cfg.relay_max_reservations == 32

    monkeypatch.setenv("IPFS_LITE_ENABLE_RELAY", "true")
    monkeypatch.setenv("IPFS_LITE_RELAY_DURATION", "1800")
    monkeypatch.setenv("IPFS_LITE_RELAY_DATA_LIMIT", "1048576")
    monkeypatch.setenv("IPFS_LITE_RELAY_MAX_CIRCUIT_CONNS", "16")
    monkeypatch.setenv("IPFS_LITE_RELAY_MAX_RESERVATIONS", "8")

    env_cfg = Config()
    assert env_cfg.enable_relay is True
    assert env_cfg.relay_duration == 1800
    assert env_cfg.relay_data_limit == 1048576
    assert env_cfg.relay_max_circuit_conns == 16
    assert env_cfg.relay_max_reservations == 8


def test_relay_config_rejects_non_positive_limits() -> None:
    with pytest.raises(ValueError, match="Relay limit parameters"):
        Config(relay_duration=0)
    with pytest.raises(ValueError, match="Relay limit parameters"):
        Config(relay_max_circuit_conns=-1)


def test_relay_cli_flags() -> None:
    parser = get_parser()
    args = parser.parse_args(
        [
            "daemon",
            "--enable-relay",
            "--relay-duration",
            "900",
            "--relay-data-limit",
            "2048",
            "--relay-max-circuit-conns",
            "10",
            "--relay-max-reservations",
            "5",
        ]
    )
    assert args.enable_relay is True
    assert args.relay_duration == 900
    assert args.relay_data_limit == 2048
    assert args.relay_max_circuit_conns == 10
    assert args.relay_max_reservations == 5


@pytest.mark.trio
async def test_peer_starts_and_stops_circuit_relay_v2() -> None:
    cfg = Config(
        blockstore_type="memory",
        enable_relay=True,
        relay_duration=600,
        relay_data_limit=1024 * 1024,
        relay_max_circuit_conns=8,
        relay_max_reservations=4,
        reprovide_interval_seconds=-1,
    )
    peer = Peer(cfg, listen_addrs=["/ip4/127.0.0.1/tcp/0"])
    await peer.start()
    try:
        assert peer._relay_protocol is not None
        assert peer._relay_protocol.allow_hop is True
        protocols = peer.host._host.get_mux().get_protocols()
        assert PROTOCOL_ID in protocols
        assert STOP_PROTOCOL_ID in protocols
    finally:
        await peer.close()

    assert peer._relay_protocol is None


@pytest.mark.trio
async def test_peer_offline_does_not_start_relay() -> None:
    cfg = Config(
        offline=True,
        blockstore_type="memory",
        enable_relay=True,
        reprovide_interval_seconds=-1,
    )
    peer = Peer(cfg, listen_addrs=["/ip4/127.0.0.1/tcp/0"])
    await peer.start()
    try:
        assert peer._relay_protocol is None
    finally:
        await peer.close()
