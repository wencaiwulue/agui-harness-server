ARG TARGETARCH=arm64

FROM python:3.11-bookworm AS python

FROM node:22-bookworm-slim
ARG TARGETARCH
# Copy Python from python stage
COPY --from=python /usr/local /usr/local
# Node's slim image does not include the OpenSSL runtime required by Python.
RUN apt-get update && \
    apt-get install -y --no-install-recommends libssl3 libsqlite3-0 bubblewrap libpq5 && \
    rm -rf /var/lib/apt/lists/*
# Create non-root user (matches control-plane for consistency)
RUN useradd --create-home --uid 10001 harness
WORKDIR /opt/app
# Copy codex binary from tarball
COPY deploy/codex-*.tar.gz /tmp/
RUN if [ "$TARGETARCH" = "arm64" ]; then asset_arch=aarch64; \
    elif [ "$TARGETARCH" = "amd64" ]; then asset_arch=x86_64; \
    else echo "Unsupported TARGETARCH: $TARGETARCH" >&2; exit 1; fi && \
    tar -xzf /tmp/codex-${asset_arch}-unknown-linux-musl.tar.gz -C /usr/local/bin && \
    mv /usr/local/bin/codex-${asset_arch}-unknown-linux-musl /usr/local/bin/codex && \
    chmod +x /usr/local/bin/codex && \
    rm /tmp/codex-*-unknown-linux-musl.tar.gz
# Copy project files and install dependencies
COPY pyproject.toml ./
COPY deploy/constraints.txt /opt/constraints.txt
COPY src ./src
COPY wheelhouse ./wheelhouse
COPY wheelhouse-amd64 ./wheelhouse-amd64
# Give harness user ownership of /opt/app for pip/venv to work
RUN chown -R harness:harness /opt/app && chmod -R ugo+rX /opt/app && chmod ugo+r /opt/constraints.txt
USER 10001
# Create venv and install from wheelhouse
ENV PIP_NO_SELF_CHECK=1 PIP_NO_INDEX=1
RUN python3 -m venv /opt/app/venv && \
    /opt/app/venv/bin/pip install --no-cache-dir --no-index --find-links=/opt/app/wheelhouse --find-links=/opt/app/wheelhouse-amd64 --constraint /opt/constraints.txt --no-build-isolation .
ENV PATH="/opt/app/venv/bin:${PATH}" PYTHONUNBUFFERED=1
EXPOSE 8080
CMD ["python", "-m", "agui_harness.runner.app"]
