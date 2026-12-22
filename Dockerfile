# syntax=docker/dockerfile:1.7
#
# One image for every role (api, worker, migrate): the Kubernetes manifests pick the
# subcommand. Built in a full Rust image, shipped on distroless: no shell, no
# package manager, runs as a non-root user. TLS is rustls, so no OpenSSL either.

FROM rust:1-slim-bookworm AS build
WORKDIR /src
COPY . .
# Cache mounts keep the cargo registry and target dir between builds, so a code
# change recompiles only the workspace crates, not all dependencies.
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/target \
    cargo build --release --locked -p conveyor \
    && cp target/release/conveyor /conveyor

FROM gcr.io/distroless/cc-debian12:nonroot
COPY --from=build /conveyor /usr/local/bin/conveyor
# Numeric UID so Kubernetes can verify runAsNonRoot (65532 = distroless nonroot).
USER 65532:65532
EXPOSE 8080 9090
ENTRYPOINT ["/usr/local/bin/conveyor"]
CMD ["serve"]
