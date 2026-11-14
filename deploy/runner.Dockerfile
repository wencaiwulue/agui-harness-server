FROM python:3.11-slim AS python-base

FROM node:22-bookworm-slim
# Copy Python from python:3.11-slim
COPY --from=python-base /usr/local /usr/local
# Create non-root user (matches control-plane for consistency)
RUN useradd --create-home --uid 10001 harness
WORKDIR /opt/app
# Copy codex binary from tarball
COPY codex-aarch64-unknown-linux-musl.tar.gz /tmp/
RUN tar -xzf /tmp/codex-aarch64-unknown-linux-musl.tar.gz -C /usr/local/bin && chmod +x /usr/local/bin/codex && rm /tmp/codex-aarch64-unknown-linux-musl.tar.gz
# Copy project files and install dependencies
COPY pyproject.toml ./
COPY deploy/constraints.txt ./
COPY src ./src
COPY wheelhouse ./wheelhouse
# Create venv and install from wheelhouse
ENV PIP_NO_SELF_CHECK=1 PIP_NO_INDEX=1
RUN python3 -m venv /opt/venv && /opt/venv/bin/pip install --no-cache-dir --no-index --find-links=wheelhouse --constraint constraints.txt --no-build-isolation .
USER 10001
ENV PATH="/opt/venv/bin:${PATH}" PYTHONUNBUFFERED=1
EXPOSE 8080
CMD ["python", "-m", "agui_harness.runner.app"]
