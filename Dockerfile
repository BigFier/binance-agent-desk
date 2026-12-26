FROM python:3.11-slim

WORKDIR /app

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONIOENCODING=utf-8

COPY pyproject.toml README.md ba.py ./
COPY src ./src
COPY static ./static
COPY data/asset_taxonomy.json ./data/asset_taxonomy.json

RUN pip install --no-cache-dir --upgrade pip && \
    pip install --no-cache-dir .

EXPOSE 8890

HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
  CMD python -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8890/api/health', timeout=3)"

CMD ["desk", "cockpit", "--host", "0.0.0.0", "--port", "8890"]
