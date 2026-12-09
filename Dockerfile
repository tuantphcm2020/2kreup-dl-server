FROM python:3.11-slim

# Cài FFmpeg, curl, unzip, Node.js và Deno (JS runtime chính thức của yt-dlp để giải mã luồng YouTube)
RUN apt-get update && apt-get install -y --no-install-recommends \
    ffmpeg nodejs ca-certificates curl unzip \
    && rm -rf /var/lib/apt/lists/*

# Cài Deno vào /usr/local/bin/deno (hỗ trợ cả x86_64 và arm64)
RUN ARCH="$(uname -m)" && \
    if [ "$ARCH" = "aarch64" ] || [ "$ARCH" = "arm64" ]; then \
      DENO_ARCH="aarch64-unknown-linux-gnu"; \
    else \
      DENO_ARCH="x86_64-unknown-linux-gnu"; \
    fi && \
    curl -fsSL "https://github.com/denoland/deno/releases/latest/download/deno-${DENO_ARCH}.zip" -o /tmp/deno.zip && \
    unzip -q /tmp/deno.zip -d /usr/local/bin && \
    chmod +x /usr/local/bin/deno && \
    rm -f /tmp/deno.zip && \
    deno --version

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir --upgrade pip && \
    pip install --no-cache-dir -r requirements.txt

COPY app.py .

ENV HOME=/tmp \
    XDG_CACHE_HOME=/tmp/.cache \
    PATH="/usr/local/bin:${PATH}" \
    PORT=7860

RUN mkdir -p /tmp/.cache /tmp/2kreup_dl && chmod -R 777 /app /tmp/.cache /tmp/2kreup_dl

EXPOSE 7860

CMD ["uvicorn", "app:app", "--host", "0.0.0.0", "--port", "7860", "--workers", "1"]
