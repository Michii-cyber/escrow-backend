# syntax=docker/dockerfile:1
# Build: docker build -t skillescrow-backend .
FROM lukemathwalker/cargo-chef:latest-rust-1-bookworm AS chef
WORKDIR /src

FROM chef AS planner
COPY Cargo.toml Cargo.lock rust-toolchain.toml rustfmt.toml ./
COPY crates ./crates
RUN cargo chef prepare --recipe-path recipe.json

FROM chef AS build
# aws-lc-rs (the JWT crypto backend) compiles a little C; the full image already has the toolchain.
COPY --from=planner /src/recipe.json recipe.json
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    cargo chef cook --release --locked --recipe-path recipe.json
COPY Cargo.toml Cargo.lock rust-toolchain.toml rustfmt.toml ./
COPY crates ./crates
# .git is not in the build context; pass `--build-arg GIT_COMMIT=$(git rev-parse --short=12 HEAD)` for GET /version.
ARG GIT_COMMIT=unknown
ENV GIT_COMMIT=$GIT_COMMIT
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    cargo build --release --locked -p escrowd && cp target/release/escrowd /escrowd

FROM debian:bookworm-slim
LABEL org.opencontainers.image.source="https://github.com/Soroban-escrow/escrow-backend" \
      org.opencontainers.image.description="SkillEscrow backend (escrowd)"
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --system --uid 10001 --no-create-home escrow
COPY --from=build /escrowd /usr/local/bin/escrowd
USER escrow
ENV PORT=3001 LOG_FORMAT=json
EXPOSE 3001
HEALTHCHECK --interval=30s --timeout=8s --start-period=20s --retries=3 CMD ["escrowd", "healthcheck"]
# `all` runs the API and the worker in one process. Use `serve` and `worker` to scale them apart.
ENTRYPOINT ["escrowd"]
CMD ["all"]
