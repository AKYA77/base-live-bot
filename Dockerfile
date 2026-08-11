FROM rust:1.79-slim as builder
WORKDIR /app
RUN apt-get update && apt-get install -y pkg-config libssl-dev && rm -rf /var/lib/apt/lists/*
COPY Cargo.toml ./
COPY src ./src
RUN cargo build --release

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y ca-certificates libsqlite3-0 curl && rm -rf /var/lib/apt/lists/* && useradd -m -u 1000 botuser && mkdir -p /data && chown botuser:botuser /data
COPY --from=builder /app/target/release/base-paper-bot /usr/local/bin/bot
USER botuser
WORKDIR /data
ENV PORT=8000
ENV DB_PATH=/data/paper_opps.db
ENV RUST_LOG=info
EXPOSE 8000
HEALTHCHECK --interval=30s --timeout=3s --start-period=10s CMD curl -f http://localhost:${PORT}/api/health || exit 1
CMD ["bot"]
