ARG TARGETARCH
ARG PYTHON_IMAGE=python:3.11-slim

FROM ${PYTHON_IMAGE}
ARG TARGETARCH
RUN apt-get update && apt-get install -y --no-install-recommends libpq5 && rm -rf /var/lib/apt/lists/*
RUN useradd --create-home --uid 10001 harness
WORKDIR /opt/app
COPY pyproject.toml ./
COPY deploy/constraints.txt /opt/constraints.txt
COPY src ./src
COPY wheelhouse ./wheelhouse
COPY wheelhouse-amd64 ./wheelhouse-amd64
# Give harness user ownership of /opt/app for pip to work
RUN chown -R harness:harness /opt/app && chmod -R ugo+rX /opt/app && chmod ugo+r /opt/constraints.txt
USER 10001
ENV PIP_NO_SELF_CHECK=1 PIP_NO_INDEX=1
RUN pip install --no-cache-dir --no-index --find-links=/opt/app/wheelhouse --find-links=/opt/app/wheelhouse-amd64 --constraint /opt/constraints.txt --no-build-isolation .
ENV PYTHONUNBUFFERED=1 AH_DATABASE_URL=sqlite+aiosqlite:////data/harness.db
CMD ["python", "-m", "uvicorn", "agui_harness.api.app:create_app", "--factory", "--host", "0.0.0.0", "--port", "8000", "--workers", "1"]
