FROM python:3.11-slim

# Cài FFmpeg để ghép hình + tiếng chuẩn H.264/AAC mở mượt trên mọi điện thoại
RUN apt-get update && apt-get install -y --no-install-recommends \
    ffmpeg ca-certificates \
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
