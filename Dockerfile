FROM python:3.11-slim

WORKDIR /app

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app/src \
    SPIN_PUMP_DB_PATH=/data/spin_pump.db

COPY pyproject.toml requirements.txt README.md ./
COPY src ./src
COPY tests ./tests
COPY docs ./docs

RUN mkdir -p /data

EXPOSE 8000

CMD ["python3", "-m", "spin_pump_reduce.cli", "serve", "--host", "0.0.0.0", "--port", "8000"]
