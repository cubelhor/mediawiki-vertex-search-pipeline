# syntax=docker/dockerfile:1
FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1 \
    SOURCE_GCP_PROJECT="prj-c9ec-ing-ds-dev-ec" \
    GCP_REGION="europe-west4" \
    WIKI_GCS_BUCKET="aow-mediawiki-ew4-c9ec" \
    WIKI_GCS_PREFIX="" \
    BQ_GCP_PROJECT="prj-c9ec-data-dom-dev-ec" \
    BQ_LOCATION="europe-west4" \
    BQ_SOURCE_DATASET="aow_ew4" \
    BQ_AUTHORIZED_VIEW_DATASET="wiki_vertex_authorized_ew4" \
    TARGET_VERTEX_PROJECT="prj-7efd-everydai-dev-4f9a" \
    TARGET_VERTEX_PROJECT_NUMBER="7016082038" \
    VERTEX_LOCATION="eu" \
    SYNC_CACHE_FROM_GCS="true"

# System CA certificates (Airbus internal root CA is mounted at runtime via Secret Manager -> MEDIAWIKI_CA_BUNDLE)
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/*

# Run as non-root user for least-privilege container execution
RUN useradd --create-home --uid 10001 --shell /usr/sbin/nologin appuser

WORKDIR /app

COPY requirements.txt /app/
RUN pip install --no-cache-dir -r /app/requirements.txt

# Copy only the lean action=parse pipeline modules (wikimedia-data/, tests/, diagrams, and secrets excluded)
COPY wiki_utils.py \
     1_crawl_html.py \
     2_chunk_html.py \
     3_deploy_gcp.py \
     4_evaluate.py \
     run_pipeline.py \
     /app/

RUN mkdir -p /app/wikimedia-data && chown -R appuser:appuser /app

USER appuser

ENTRYPOINT ["python", "/app/run_pipeline.py"]
