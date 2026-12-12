# Multi-stage Docker E2E test image: compiles Linux `pi-mcp` and runs it against
# real `@earendil-works/pi-coding-agent` backed by a local OpenAI-compatible fake-LLM.
FROM rust:1-bookworm AS builder

WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY .cargo ./.cargo
COPY src ./src

RUN cargo build --locked --bin pi-mcp

FROM node:24-bookworm-slim

ARG PI_VERSION=1.10.0
ENV EXPECTED_PI_VERSION=${PI_VERSION}

RUN npm i -g --no-audit --no-fund "@earendil-works/pi-coding-agent@${PI_VERSION}" \
    && pi --version

COPY --from=builder /src/target/debug/pi-mcp /usr/local/bin/pi-mcp

WORKDIR /e2e
COPY tests/e2e-docker/fake-llm.mjs tests/e2e-docker/run-e2e.mjs tests/e2e-docker/run-e2e.sh /e2e/
RUN chmod +x /e2e/run-e2e.sh

ENTRYPOINT ["bash", "/e2e/run-e2e.sh"]
