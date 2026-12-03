# syntax=docker/dockerfile:1

ARG REGISTRY=docker.io
ARG DOCKER_CLI_VERSION=24.0.9
ARG DOCKER_CLI_SHA256=692ecfc28333485d184f628b74c25b2894cee9495a51a5418ba60ef95bf733ca

FROM ${REGISTRY}/library/debian:bookworm-slim

ARG DOCKER_CLI_VERSION
ARG DOCKER_CLI_SHA256

LABEL org.opencontainers.image.title="aionui-server" \
      org.opencontainers.image.description="AionCore backend + AionUi static proxy + GitHub/Docker tooling" \
      org.opencontainers.image.source="https://github.com/luhcow/AionCore"

ENV DEBIAN_FRONTEND=noninteractive \
    TZ=Asia/Shanghai \
    HOME=/root \
    PATH="/opt/aionui:/opt/aionui/host-bin:/root/.local/bin:/usr/local/bin:${PATH}"

RUN apt-get update && apt-get install -y --no-install-recommends \
      ca-certificates \
      curl \
      git \
      python3 \
      python3-yaml \
      sqlite3 \
      jq \
      tzdata \
      libicu-dev \
      libssl3 \
      procps \
      tini \
    && mkdir -p -m 755 /etc/apt/keyrings \
    && curl -fsSL https://cli.github.com/packages/githubcli-archive-keyring.gpg \
      | tee /etc/apt/keyrings/githubcli-archive-keyring.gpg >/dev/null \
    && chmod go+r /etc/apt/keyrings/githubcli-archive-keyring.gpg \
    && echo "deb [arch=$(dpkg --print-architecture) signed-by=/etc/apt/keyrings/githubcli-archive-keyring.gpg] https://cli.github.com/packages stable main" \
      | tee /etc/apt/sources.list.d/github-cli.list >/dev/null \
    && apt-get update && apt-get install -y --no-install-recommends gh \
    && rm -rf /var/lib/apt/lists/*

# Static docker CLI (for managing sibling containers like trendradar per AGENTS.md)
RUN curl -fsSL "https://download.docker.com/linux/static/stable/x86_64/docker-${DOCKER_CLI_VERSION}.tgz" -o /tmp/docker.tgz && \
    echo "${DOCKER_CLI_SHA256}  /tmp/docker.tgz" | sha256sum -c - && \
    tar -xz --strip-components=1 -C /usr/local/bin -f /tmp/docker.tgz docker/docker && \
    rm -f /tmp/docker.tgz && \
    chmod +x /usr/local/bin/docker

WORKDIR /opt/aionui
COPY .dist/aioncore /opt/aionui/aioncore
COPY .dist/aionui-static-proxy /opt/aionui/aionui-static-proxy
COPY .dist/static /opt/aionui/static
COPY .dist/LICENSE /opt/aionui/licenses/LICENSE
COPY entrypoint.sh /opt/aionui/entrypoint.sh

RUN mkdir -p /opt/aionui/host-bin /opt/aionui/licenses /data /workspace /root/.gemini/antigravity-cli && \
    chmod +x /opt/aionui/aioncore /opt/aionui/aionui-static-proxy /opt/aionui/entrypoint.sh && \
    ln -sf /opt/aionui/aioncore /usr/local/bin/aioncore

VOLUME ["/data"]
EXPOSE 25808
WORKDIR /workspace

ENTRYPOINT ["/usr/bin/tini", "--", "/opt/aionui/entrypoint.sh"]
