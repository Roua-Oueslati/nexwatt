# Une seule image paramétrée : docker build --build-arg SERVICE=producer -t nexwatt/producer:1.0 .
FROM python:3.13-slim
ARG SERVICE
ARG APP_VERSION=1.0
RUN test -n "$SERVICE" || (echo "Erreur : --build-arg SERVICE=<nom> est obligatoire" && false)
ENV SERVICE=$SERVICE \
    APP_VERSION=$APP_VERSION \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app/common:/app
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY common ./common
COPY services/__init__.py ./services/__init__.py
COPY services/$SERVICE ./services/$SERVICE
USER 10001
EXPOSE 8000
CMD ["python", "-m", "nexwatt_common.serve"]
