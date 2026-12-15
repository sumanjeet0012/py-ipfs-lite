import pytest

from py_ipfs_lite.config import Config
from py_ipfs_lite.exceptions import BlockNotFoundError
from py_ipfs_lite.parser import get_parser
from py_ipfs_lite.peer.core import Peer


def test_config_bitswap_default_and_env(monkeypatch: pytest.MonkeyPatch) -> None:
    cfg = Config()
    assert cfg.enable_bitswap is True

    monkeypatch.setenv("IPFS_LITE_ENABLE_BITSWAP", "false")
    assert Config().enable_bitswap is False

    monkeypatch.setenv("IPFS_LITE_ENABLE_BITSWAP", "0")
    assert Config().enable_bitswap is False

    monkeypatch.setenv("IPFS_LITE_ENABLE_BITSWAP", "true")
    assert Config().enable_bitswap is True


def test_parser_bitswap_flags() -> None:
    parser = get_parser()
    args_default = parser.parse_args(["daemon"])
    assert args_default.enable_bitswap is True

    args_disabled = parser.parse_args(["daemon", "--no-enable-bitswap"])
    assert args_disabled.enable_bitswap is False

    args_enabled = parser.parse_args(["daemon", "--enable-bitswap"])
    assert args_enabled.enable_bitswap is True


@pytest.mark.trio
async def test_peer_with_bitswap_disabled() -> None:
    cfg = Config(offline=True, enable_bitswap=False, blockstore_type="memory")
    async with Peer(cfg) as peer:
        assert peer.exchange() is None
        assert peer.dag_service is None

        with pytest.raises(RuntimeError, match="Bitswap exchange is disabled"):
            peer.session()

        with pytest.raises(BlockNotFoundError, match="Bitswap disabled"):
            await peer.fetch_block(
                "bafkreihdwdcefgh4dqkjv67uzcmw7ojee6xedzdetojuzjevtenxquvyku"
            )
