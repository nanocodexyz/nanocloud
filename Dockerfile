# syntax=docker/dockerfile:1.7
FROM rust:1.100-slim-trixie AS build
ENV SHIPPY_REMOTE_BUILD=0
WORKDIR /src
COPY . .
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/usr/local/cargo/git \
    --mount=type=cache,target=/src/target \
    cargo build --release --locked && cp target/release/nanocloud /nanocloud

FROM gcr.io/distroless/cc-debian13:nonroot AS api
COPY --from=build /nanocloud /usr/local/bin/nanocloud
ENTRYPOINT ["/usr/local/bin/nanocloud"]
CMD ["serve"]

FROM debian:trixie-slim AS hand
RUN useradd --uid 1000 --create-home hand && install -d -o 1000 -g 1000 /work
COPY --from=build /nanocloud /usr/local/bin/nanocloud
USER 1000
WORKDIR /work
ENTRYPOINT ["/usr/local/bin/nanocloud"]
CMD ["hand"]
