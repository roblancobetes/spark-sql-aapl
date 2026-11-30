FROM python:3.11-slim-bookworm

# Java 17 es lo que necesita Spark; procps lo usan los scripts de arranque
RUN apt-get update \
 && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps \
 && rm -rf /var/lib/apt/lists/*

RUN pip install --no-cache-dir pyspark==3.5.3

ENV PYTHONUNBUFFERED=1
WORKDIR /app

# El código no se copia a la imagen: llega por el volumen de compose.yaml
CMD ["python", "src/soluciones.py"]