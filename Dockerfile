FROM python:3.12-slim AS build

ENV PYTHONDONTWRITEBYTECODE=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /build

COPY requirements.lock pyproject.toml README.md ./
COPY src ./src

RUN python -m pip install --require-hashes --prefix /install -r requirements.lock \
    && python -m pip install --no-deps --prefix /install .

FROM python:3.12-slim AS runtime

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONUTF8=1

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates git \
    && rm -rf /var/lib/apt/lists/* \
    && git config --system --add safe.directory '*' \
    && groupadd --gid 10001 daas \
    && useradd --uid 10001 --gid 10001 --home-dir /home/daas --create-home daas

COPY --from=build /install /usr/local

WORKDIR /app
USER daas
EXPOSE 8093

HEALTHCHECK --interval=30s --timeout=3s --start-period=5s --retries=3 \
    CMD ["python", "-c", "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8093/healthz', timeout=2).read()"]

CMD ["python", "-m", "daas_analyzer.main"]
