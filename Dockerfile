# syntax=docker/dockerfile:1.7
ARG BIN=bin-source

FROM rust:1.97-slim-trixie@sha256:8e8cf8f7fd54a2d23d5a743b3a03f56e26b6c774276c33fa0595111704ebb15c AS build
ENV SHIPPY_REMOTE_BUILD=0
WORKDIR /src
COPY . .
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/usr/local/cargo/git \
    --mount=type=cache,target=/src/target \
    cargo build --release --locked && cp target/release/nanocloud /nanocloud

FROM scratch AS bin-source
COPY --from=build /nanocloud /nanocloud

FROM scratch AS bin-prebuilt
COPY --from=prebuilt --chmod=755 nanocloud /nanocloud

FROM ${BIN} AS bin

FROM gcr.io/distroless/cc-debian13:nonroot@sha256:147226966a55b5d45e282d5c504872f2b0abcc2ef2a3a7eba44f8e175f872bdd AS api
COPY --from=bin /nanocloud /usr/local/bin/nanocloud
ENTRYPOINT ["/usr/local/bin/nanocloud"]
CMD ["serve"]

FROM debian:trixie-slim@sha256:8aa5a7bf5a1955bddbe7d74fcdd0b91ab30e74362a8b73af672b0481b35b44a0 AS hand
RUN useradd --uid 1000 --create-home hand && install -d -o 1000 -g 1000 /work
COPY --from=bin /nanocloud /usr/local/bin/nanocloud
USER 1000
WORKDIR /work
ENTRYPOINT ["/usr/local/bin/nanocloud"]
CMD ["hand"]
