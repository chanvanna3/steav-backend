FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1

# Install ffmpeg, Khmer fonts for subtitle burning (libass + HarfBuzz), and curl for healthchecks
RUN apt-get update && apt-get install -y --no-install-recommends \
    ffmpeg \
    libass9 \
    libharfbuzz0b \
    fonts-khmeros \
    fonts-noto-core \
    fontconfig \
    curl \
    && fc-cache -f \
    && ffmpeg -hide_banner -filters 2>&1 | grep -q 'subtitles.*libass' \
    && fc-match -f '%{family}\n' 'Noto Sans Khmer' | grep -qi 'Noto Sans Khmer' \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

COPY requirements.txt .
RUN pip install --upgrade pip && pip install -r requirements.txt

COPY . .

RUN mkdir -p /app/storage/uploads /app/storage/temp /app/storage/outputs /app/storage/cache

EXPOSE 8000

CMD ["sh", "-c", "uvicorn main:app --host 0.0.0.0 --port ${PORT:-8000}"]
