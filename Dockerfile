# syntax=docker/dockerfile:1.7
#
# One image for every role (api, worker, migrate): the Kubernetes manifests pick the
# subcommand. Built in a full Rust image, shipped on distroless: no shell, no
# package manager, runs as a non-root user. TLS is rustls, so no OpenSSL either.
#
# cargo-chef splits the build: `planner` reduces the workspace to a recipe of its
# dependencies, `build` compiles that recipe in its own layer, then the workspace.
# The dependency layer changes only when Cargo.toml or Cargo.lock does, so a code
# change rebuilds just the workspace crates, even on a CI runner with no cache
# mounts.

FROM lukemathwalker/cargo-chef:0.1.79-rust-1-slim-bookworm AS chef
WORKDIR /src

FROM chef AS planner
COPY . .
RUN cargo chef prepare --recipe-path recipe.json

FROM chef AS build
COPY --from=planner /src/recipe.json recipe.json
RUN cargo chef cook --release --locked -p conveyor --recipe-path recipe.json
COPY . .
RUN cargo build --release --locked -p conveyor \
    && cp target/release/conveyor /conveyor

FROM gcr.io/distroless/cc-debian12:nonroot
COPY --from=build /conveyor /usr/local/bin/conveyor
# Numeric UID so Kubernetes can verify runAsNonRoot (65532 = distroless nonroot).
USER 65532:65532
EXPOSE 8080 9090
ENTRYPOINT ["/usr/local/bin/conveyor"]
CMD ["serve"]
