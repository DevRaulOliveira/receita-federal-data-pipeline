FROM python:3.12-slim-bookworm

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PYTHONPATH=/app

WORKDIR /app

COPY requirements.txt ./
RUN pip install --no-cache-dir --upgrade pip \
    && pip install --no-cache-dir -r requirements.txt

COPY main.py ./
COPY src/ ./src/
COPY sql/ ./sql/

RUN useradd --create-home --uid 1000 app \
    && mkdir -p \
        /app/data/raw/socios \
        /app/data/raw/empresas \
        /app/data/processed \
        /app/data/state \
        /app/data/audit \
    && chown -R app:app /app

USER app

ENTRYPOINT ["python", "main.py"]
CMD ["--dataset", "socios"]