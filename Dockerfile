FROM ubuntu:24.04 AS build
RUN apt-get update \
 && apt-get install -y --no-install-recommends g++ cmake ninja-build \
 && rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY CMakeLists.txt ./
COPY src ./src
COPY dashboard ./dashboard
# At most six compilers at once, so that a machine with many cores does not run out of memory.
RUN cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release -DSTRATA_BUILD_TESTS=OFF \
 && ninja -C build -j "$(( $(nproc) < 6 ? $(nproc) : 6 ))"

FROM ubuntu:24.04
RUN useradd --create-home strata && mkdir /data && chown strata /data
COPY --from=build /src/build/stratad /src/build/strata /src/build/strata-demo \
     /src/build/strata-chaos /src/build/strata-cluster-bench /usr/local/bin/
USER strata
VOLUME /data
EXPOSE 8090
CMD ["strata-demo", "--bind", "0.0.0.0", "--data", "/data/demo"]
