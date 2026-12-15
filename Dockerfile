FROM python:3.12-slim

# Set environment variables
ENV MALLOC_ARENA_MAX=2 \
    MALLOC_MMAP_THRESHOLD_=131072 \
    PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1
# Set timezone to IST
ENV TZ=Asia/Kolkata

# Install system dependencies required for cryptography (e.g. fastecdsa used by libp2p)
# Also install jemalloc to replace glibc malloc — jemalloc has much better
# fragmentation handling and actively returns memory to the OS.
RUN apt-get update && apt-get install -y --no-install-recommends \
    git \
    build-essential \
    libgmp-dev \
    tzdata \
    libjemalloc2 \
    && rm -rf /var/lib/apt/lists/*

# Use jemalloc as the memory allocator to prevent RSS growth from
# C-level allocation fragmentation (OpenSSL encrypt/decrypt cycles,
# aioquic packet buffers, etc.)
# - background_thread:true: use background threads for arena decay
# - dirty_decay_ms/muzzy_decay_ms: reclaim unused pages after about one second
# - narenas:4: limit arenas to reduce idle memory overhead
ENV LD_PRELOAD=libjemalloc.so.2 \
    MALLOC_CONF=background_thread:true,dirty_decay_ms:1000,muzzy_decay_ms:1000,narenas:4

# Set working directory
WORKDIR /app

# Install uv
RUN pip install uv

# Copy project files
COPY . .

# Install the application
RUN uv pip install --system --no-cache .

# Enable PubSub, Circuit Relay v2, libp2p metrics, and production connection watermarks by default;
# disable Bitswap in the default container image
ENV IPFS_LITE_ENABLE_BITSWAP=false \
    IPFS_LITE_ENABLE_PUBSUB=true \
    IPFS_LITE_ENABLE_RELAY=true \
    IPFS_LITE_ENABLE_LIBP2P_METRICS=true \
    IPFS_LITE_CONN_MGR_LOW_WATER=400 \
    IPFS_LITE_CONN_MGR_HIGH_WATER=500

# Declare data volume for persistent storage
VOLUME ["/app/.py_ipfs_lite"]

# Expose the API and Swarm ports
EXPOSE 5001
EXPOSE 4001/tcp 4001/udp

# Set the entrypoint to the CLI
ENTRYPOINT ["py-ipfs-lite"]
CMD ["--help"]
