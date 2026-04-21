# syntax=docker/dockerfile:1.6
FROM python:3.11-slim

# confluent-kafka 2.4.0 ships a manylinux wheel — no build deps required.
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

WORKDIR /app

COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt

COPY producer.py ./

# Non-root runtime user.
RUN useradd --system --uid 1001 --home-dir /app --shell /usr/sbin/nologin producer \
 && chown -R producer:producer /app
USER producer

CMD ["python", "producer.py"]
