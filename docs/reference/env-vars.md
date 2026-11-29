# Environment Variable Reference

All `IPFS_LITE_*` environment variables understood by the daemon and library.
Every variable is optional; defaults are shown.

## Networking & connection management

| Variable                           | Default              | Description                                                                                                               |
| ---------------------------------- | -------------------- | ------------------------------------------------------------------------------------------------------------------------- |
| `IPFS_LITE_CONN_MGR_LOW_WATER`     | `50`                 | Minimum connections; auto-connector dials when below this.                                                                |
| `IPFS_LITE_CONN_MGR_HIGH_WATER`    | `100`                | High watermark; above it connection pruning kicks in. Hard cap = high + 50.                                               |
| `IPFS_LITE_CONN_MGR_INBOUND_SLOTS` | *(max − min)*        | Explicit inbound admission slot count for the post-handshake limiter. Set this to leave inbound headroom on public nodes. |
| `IPFS_LITE_BOOTSTRAP_PEERS`        | libp2p bootstrappers | Comma-separated multiaddrs used as bootstrap/DHT entry points.                                                            |
| `IPFS_LITE_ANNOUNCE_ADDRS`         | —                    | Comma-separated multiaddrs advertised via Identify instead of the (unreachable) listen addresses.                         |
| `IPFS_LITE_TRANSPORTS`             | `tcp,ws,quic`        | Comma-separated libp2p transports to enable (`tcp`, `ws`, `quic`).                                                        |
| `IPFS_LITE_SEED`                   | —                    | Deterministic Ed25519 identity seed used by the CLI when `--seed` is not passed.                                          |
| `IPFS_LITE_PORT`                   | `4001`               | Default P2P listen port for daemon/container configuration.                                                               |
| `IPFS_LITE_API_PORT`               | `5001`               | Default HTTP API port for daemon/container configuration.                                                                 |
| `IPFS_LITE_PEERSTORE_MAX_PEERS`    | `4000`               | Maximum peers retained in the persistent SQLite peerstore (`peerstore.db`).                                               |
| `IPFS_LITE_RT_WARMUP_PEERS`        | `256`                | Maximum peerstore entries re-inserted into the KadDHT routing table on startup.                                           |

## Content & storage

| Variable                 | Default                             | Description                                                                        |
| ------------------------ | ----------------------------------- | ---------------------------------------------------------------------------------- |
| *(blockstore type/path)* | filesystem / `.py_ipfs_lite/blocks` | Configured via CLI flags (`--blockstore-type`, `--blockstore-path`), not env vars. |

## PubSub / GossipSub

| Variable                                 | Default | Description                                                                                                                                                                   |
| ---------------------------------------- | ------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `IPFS_LITE_ENABLE_PUBSUB`                | `false` | Enables gossipsub and the pubsub HTTP endpoints.                                                                                                                              |
| `IPFS_LITE_PUBSUB_TOPICS`                | —       | Comma-separated topics joined at startup (protected from auto-leave).                                                                                                         |
| `IPFS_LITE_PUBSUB_AUTO_JOIN_MIN_PEERS`   | `2`     | Adaptive topic discovery threshold. **`0` disables adaptive auto-join AND persisted-topic rejoin** (recommended on public nodes that should not inherit high-traffic meshes). |
| `IPFS_LITE_GOSSIPSUB_DEGREE`             | `6`     | Target mesh degree.                                                                                                                                                           |
| `IPFS_LITE_GOSSIPSUB_DEGREE_LOW`         | `4`     | GossipSub mesh degree lower bound.                                                                                                                                            |
| `IPFS_LITE_GOSSIPSUB_DEGREE_HIGH`        | `12`    | GossipSub mesh degree upper bound.                                                                                                                                            |
| `IPFS_LITE_GOSSIPSUB_HEARTBEAT_INTERVAL` | `1.0`   | GossipSub heartbeat interval in seconds.                                                                                                                                      |
| `IPFS_LITE_GOSSIPSUB_TTL`                | `60`    | GossipSub message time-to-live in seconds.                                                                                                                                    |

## Observability

| Variable                           | Default | Description                                                                                      |
| ---------------------------------- | ------- | ------------------------------------------------------------------------------------------------ |
| `IPFS_LITE_ENABLE_LIBP2P_METRICS`  | `true`  | Attach py-libp2p Prometheus metric hooks.                                                        |
| `IPFS_LITE_MEMORY_TRACING`         | off     | Set to a truthy value (`1`, `true`, `yes`, `on`) to enable `tracemalloc` at package import time. |
| `IPFS_LITE_MEMORY_TRACING_FRAMES`  | `25`    | Number of stack frames captured when `IPFS_LITE_MEMORY_TRACING` is enabled.                      |
| `IPFS_LITE_LEAK_WATCH`             | `1`     | Set to `0` or `false` to disable the background object-accounting leak watcher.                  |
| `IPFS_LITE_LEAK_SAMPLE_INTERVAL_S` | `10`    | Sampling interval in seconds for the leak watcher.                                               |
| `IPFS_LITE_LEAK_CAPACITY`          | `2160`  | Maximum number of samples kept in the leak watcher ring buffer.                                  |
| `IPFS_LITE_LEAK_ORPHAN_AGE_S`      | `300`   | Age threshold in seconds before a closed/detached stream is classified as orphaned.              |

> **Note (2026-08):** `IPFS_LITE_CONN_MGR_INBOUND_SLOTS` and
> `IPFS_LITE_PUBSUB_AUTO_JOIN_MIN_PEERS` were historically documented but never
> parsed by the code; both are wired up as of commit `f6c11c07` / `b41617ea`.
