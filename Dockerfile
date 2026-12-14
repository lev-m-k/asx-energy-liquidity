# The whole ASX dashboard - pipeline, dashboard build and web service - in one image.
# Fly builds this on its own machines (from GitHub Actions); nothing runs on your PC.
FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    TZ=Australia/Sydney \
    ASX_CONFIG=/srv/config.fly.json \
    ASX_DASHBOARD_ROOT=/srv \
    MPLCONFIGDIR=/tmp/matplotlib

WORKDIR /srv
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY pipeline ./pipeline
COPY dashboard ./dashboard
COPY service ./service
COPY config.fly.json ./config.fly.json

# Runs as an ordinary user. Fly mounts the volume at /data owned by root when the machine
# starts, so the start command hands /data to that user first, then drops to it.
RUN useradd --create-home appuser
EXPOSE 8080
# One worker only: the scheduler and live poller run inside the process.
CMD ["sh", "-c", "mkdir -p /data && chown appuser:appuser /data && exec setpriv --reuid=appuser --regid=appuser --init-groups uvicorn asx_local.server:app --app-dir /srv/service --host 0.0.0.0 --port 8080 --workers 1 --proxy-headers --forwarded-allow-ips '*'"]
