FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    APP_TIMEZONE=Asia/Jerusalem

WORKDIR /app

# Install minimal runtime libraries for Pillow PNG rendering & timezone data
RUN apt-get update && apt-get install -y --no-install-recommends \
    tzdata \
    libjpeg62-turbo \
    zlib1g \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY config ./config
COPY src ./src
COPY main.py .

RUN mkdir -p /app/data /app/output

# Default: run continuously every 10 minutes via APScheduler.
# Override CMD with `python main.py` for one-shot cron / GitHub Actions execution.
CMD ["python", "main.py", "--schedule", "--interval-minutes", "10"]
