# syntax=docker/dockerfile:1.7
#
# flowspec-server. Config comes from FLOWSPEC_* environment variables
# (docker-compose.yml); state lives in the /data volume.

FROM rust:1-slim-bookworm AS build
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY crates ./crates
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/target \
    cargo build --release --locked -p flowspec-server \
 && cp target/release/flowspec-server /flowspec-server

FROM debian:bookworm-slim
RUN apt-get update \
 && apt-get install -y --no-install-recommends bash ca-certificates \
 && rm -rf /var/lib/apt/lists/* \
 && useradd --create-home --uid 1000 --shell /bin/bash flowspec \
 && mkdir -p /data/flows \
 && chown -R flowspec:flowspec /data
COPY --from=build /flowspec-server /usr/local/bin/flowspec-server
USER flowspec
WORKDIR /data
ENV FLOWSPEC_DB_PATH=/data/flowspec.db \
    FLOWSPEC_FLOWS_DIR=/data/flows \
    FLOWSPEC_LISTEN_ADDR=0.0.0.0:8080 \
    RUST_LOG=info
VOLUME /data
EXPOSE 8080
ENTRYPOINT ["flowspec-server"]
