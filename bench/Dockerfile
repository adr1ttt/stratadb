# StrataDB against RocksDB, both built from source with optimisations.
# Build from the repository root: docker build -f bench/Dockerfile -t stratadb-bench .
FROM ubuntu:24.04
RUN apt-get update \
 && apt-get install -y --no-install-recommends g++ cmake ninja-build curl ca-certificates \
 && rm -rf /var/lib/apt/lists/*
ARG ROCKSDB=11.14.0
RUN mkdir /rocksdb && cd /rocksdb \
 && curl -fsSL https://github.com/facebook/rocksdb/archive/refs/tags/v${ROCKSDB}.tar.gz \
    | tar xz --strip-components=1 \
 && cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release -DPORTABLE=0 -DWITH_GFLAGS=OFF \
    -DWITH_TESTS=OFF -DWITH_BENCHMARK_TOOLS=OFF -DWITH_TOOLS=OFF -DWITH_CORE_TOOLS=OFF \
    -DWITH_LIBURING=OFF -DROCKSDB_BUILD_SHARED=OFF -DFAIL_ON_WARNINGS=OFF \
    -DCMAKE_INSTALL_PREFIX=/opt/rocksdb \
 && ninja -C build -j "$(( $(nproc) < 6 ? $(nproc) : 6 ))" install \
 && rm -rf /rocksdb
WORKDIR /src
COPY CMakeLists.txt ./
COPY src ./src
COPY dashboard ./dashboard
COPY bench ./bench
RUN cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release -DSTRATA_BUILD_TESTS=OFF \
    -DSTRATA_BUILD_BENCH=ON -DCMAKE_PREFIX_PATH=/opt/rocksdb \
 && ninja -C build -j "$(( $(nproc) < 6 ? $(nproc) : 6 ))"
VOLUME /data
ENTRYPOINT ["build/bench/storage_bench", "--dir", "/data"]
