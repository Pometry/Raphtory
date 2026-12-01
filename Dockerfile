ARG RUST_VERSION=1.89.0
ARG RAPHTORY_PROFILE="release"

FROM rust:${RUST_VERSION}-trixie AS chef
RUN cargo install cargo-chef --version 0.1.78 --locked && apt-get update && apt-get install -y --no-install-recommends protobuf-compiler libprotobuf-dev
WORKDIR /app

FROM chef AS planner
COPY . .
RUN sed -i '/default-members/d' Cargo.toml
RUN sed -i '/members = \[/,/\]/c\members = ["raphtory", "raphtory-graphql", "raphtory-server"]' Cargo.toml
RUN cargo chef prepare  --recipe-path recipe.json

FROM chef AS builder
ARG RAPHTORY_PROFILE
COPY --from=planner /app/recipe.json recipe.json
RUN cargo chef cook --profile=${RAPHTORY_PROFILE} --recipe-path recipe.json
COPY . .
RUN cargo build --profile=${RAPHTORY_PROFILE} -p raphtory-server

FROM debian:trixie-slim
ARG RAPHTORY_PROFILE
COPY --from=builder /app/target/${RAPHTORY_PROFILE}/raphtory-server /raphtory-server
WORKDIR /var/lib/raphtory
VOLUME [ "/var/lib/raphtory" ]

ENTRYPOINT ["/raphtory-server"]
CMD ["server"]
