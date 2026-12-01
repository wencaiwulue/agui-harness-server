ARG TARGETARCH

FROM python:3.11-bookworm AS python

FROM node:22-bookworm-slim
ARG TARGETARCH
COPY --from=python /usr/local /usr/local
RUN apt-get update && \
    apt-get install -y --no-install-recommends libssl3 libsqlite3-0 bubblewrap libpq5 && \
    rm -rf /var/lib/apt/lists/*
RUN useradd --create-home --uid 10001 harness
WORKDIR /opt/app
COPY pyproject.toml ./
COPY deploy/constraints.txt /opt/constraints.txt
COPY src ./src
COPY wheelhouse ./wheelhouse
COPY wheelhouse-amd64 ./wheelhouse-amd64
RUN chown -R harness:harness /opt/app && chmod -R ugo+rX /opt/app && chmod ugo+r /opt/constraints.txt
USER 10001
ENV PIP_NO_SELF_CHECK=1 PIP_NO_INDEX=1
RUN python3 -m venv /opt/app/venv && \
    /opt/app/venv/bin/pip install --no-cache-dir --no-index --find-links=/opt/app/wheelhouse --find-links=/opt/app/wheelhouse-amd64 --constraint /opt/constraints.txt --no-build-isolation .
ENV PATH="/opt/app/venv/bin:${PATH}" PYTHONUNBUFFERED=1
CMD ["python", "-m", "agui_harness.temporal.worker"]
