FROM python:3.11-slim

RUN apt-get update && apt-get install -y --no-install-recommends \
    ffmpeg ca-certificates curl \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir --upgrade pip && \
    pip install --no-cache-dir -r requirements.txt

COPY app.py .

# Tương thích tuyệt đối với user UID 1000 của Hugging Face Spaces
ENV HOME=/tmp \
    XDG_CACHE_HOME=/tmp/.cache \
    PORT=7860

RUN mkdir -p /tmp/.cache && chmod -R 777 /app /tmp/.cache

EXPOSE 7860

CMD ["uvicorn", "app:app", "--host", "0.0.0.0", "--port", "7860", "--workers", "1"]
