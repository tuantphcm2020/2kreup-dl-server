FROM python:3.11-slim

# Cài FFmpeg (ghép hình+tiếng H.264/AAC) + Node.js (JS runtime cho yt-dlp giải thử thách YouTube)
RUN apt-get update && apt-get install -y --no-install-recommends \
    ffmpeg nodejs ca-certificates curl \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir --upgrade pip && \
    pip install --no-cache-dir -r requirements.txt

COPY app.py .

ENV HOME=/tmp \
    XDG_CACHE_HOME=/tmp/.cache \
    PORT=7860

RUN mkdir -p /tmp/.cache /tmp/2kreup_dl && chmod -R 777 /app /tmp/.cache /tmp/2kreup_dl

EXPOSE 7860

CMD ["uvicorn", "app:app", "--host", "0.0.0.0", "--port", "7860", "--workers", "1"]
