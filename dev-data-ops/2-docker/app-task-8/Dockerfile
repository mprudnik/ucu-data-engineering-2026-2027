# ---------- stage 1: build ----------
FROM rust:1.91-slim-bookworm AS builder

WORKDIR /src
COPY Cargo.toml .
COPY src ./src

RUN cargo build --release

# ---------- stage 2: run ----------
# same Debian version as the builder, so glibc matches
FROM debian:bookworm-slim

RUN groupadd -r app && useradd --no-log-init -r -g app app

# take only the compiled binary from stage 1
COPY --from=builder /src/target/release/hello-world-rust /usr/local/bin/hello-world-rust

USER app:app

ENTRYPOINT ["hello-world-rust"]
