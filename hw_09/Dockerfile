FROM python:3.8-slim-bullseye
RUN apt-get update && apt-get install -y --no-install-recommends openjdk-11-jre-headless ca-certificates && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY serving/requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r requirements.txt
RUN useradd --create-home --uid 10001 service
COPY serving /app/serving
USER service
ENV PYSPARK_PYTHON=python PYTHONUNBUFFERED=1 SPARK_LOCAL_IP=127.0.0.1
EXPOSE 8000
CMD ["uvicorn", "serving.app:app", "--host", "0.0.0.0", "--port", "8000"]
