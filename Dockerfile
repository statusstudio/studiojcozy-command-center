# Multi-stage ultra-lightweight Rust Cloud Dockerfile (~25MB image, ~20MB RAM!)
FROM rust:slim AS builder
RUN apt-get update && apt-get install -y pkg-config libssl-dev && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY Cargo.toml ./
RUN mkdir src && echo "fn main() {}" > src/main.rs && cargo build --release && rm -rf src
COPY src ./src
COPY static ./static
RUN touch src/main.rs && cargo build --release

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y ca-certificates && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY --from=builder /app/target/release/studiojcozy_command_center /app/server
COPY --from=builder /app/static /app/static
ENV PORT=8080
EXPOSE 8080
CMD ["/app/server"]
