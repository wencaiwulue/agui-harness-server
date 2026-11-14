FROM python:3.11-slim
RUN useradd --create-home --uid 10001 harness
WORKDIR /opt/app
COPY pyproject.toml ./
COPY deploy/constraints.txt /opt/constraints.txt
COPY src ./src
COPY wheelhouse ./wheelhouse
ENV PIP_NO_SELF_CHECK=1 PIP_NO_INDEX=1
RUN pip install --no-cache-dir --no-index --find-links=/opt/app/wheelhouse --constraint /opt/constraints.txt --no-build-isolation .
USER 10001
ENV PYTHONUNBUFFERED=1 AH_DATABASE_URL=sqlite+aiosqlite:////data/harness.db
CMD ["python", "-m", "uvicorn", "agui_harness.api.app:create_app", "--factory", "--host", "0.0.0.0", "--port", "8000", "--workers", "1"]
