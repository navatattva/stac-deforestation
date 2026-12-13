FROM docker.io/library/python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    GDAL_DISABLE_READDIR_ON_OPEN=EMPTY_DIR \
    GDAL_HTTP_MERGE_CONSECUTIVE_RANGES=YES \
    GDAL_HTTP_MULTIPLEX=YES \
    CPL_VSIL_CURL_ALLOWED_EXTENSIONS=.tif,.tiff

WORKDIR /app

RUN apt-get update && \
    apt-get install -y --no-install-recommends libexpat1 libgomp1 && \
    rm -rf /var/lib/apt/lists/*

COPY requirements.txt .
RUN pip install --no-cache-dir --upgrade pip && \
    pip install --no-cache-dir -r requirements.txt

COPY download_sentinel_cog.py detect_deforestation.py api.py .

CMD ["python", "download_sentinel_cog.py"]
