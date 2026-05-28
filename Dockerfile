# ============================================================
# IoT Alert Monitor — Cloud Production Dockerfile
#
# Connects to the shiftr.io MQTT broker, evaluates sensor
# readings against configured thresholds, and delivers
# alerts via Telegram and hourly HTML reports via Resend.
# ============================================================

# ── Stage 1: install Python dependencies ────────────────────
FROM python:3.11-slim AS builder

WORKDIR /build

RUN pip install --upgrade pip --no-cache-dir
COPY requirements.txt .
RUN pip install --no-cache-dir --prefer-binary --prefix=/install -r requirements.txt


# ── Stage 2: minimal runtime image ──────────────────────────
FROM python:3.11-slim AS runtime

LABEL org.opencontainers.image.title="IoT Cloud Alert Monitor"
LABEL org.opencontainers.image.description="Sensor threshold checker — fires alerts via Telegram and email"
LABEL org.opencontainers.image.authors="IoT Monitoring Group 3"

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1

RUN useradd --no-create-home --uid 1001 --shell /bin/false appuser

WORKDIR /app

COPY --from=builder /install/lib /usr/local/lib
COPY --from=builder /install/bin /usr/local/bin

COPY --chown=appuser:appuser monitor.py .

USER appuser

HEALTHCHECK --interval=60s --timeout=10s --start-period=30s --retries=3 \
  CMD python -c "import paho.mqtt.client, requests; print('healthy')" || exit 1

CMD ["python", "monitor.py"]
