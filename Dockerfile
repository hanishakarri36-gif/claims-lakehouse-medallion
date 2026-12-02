FROM python:3.11-slim
RUN apt-get update && apt-get install -y --no-install-recommends openjdk-17-jre-headless && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY src ./src
COPY contracts ./contracts
COPY config ./config
ENV PYTHONPATH=/app/src
# PII_SALT must be supplied at runtime: docker run -e PII_SALT=... image
CMD ["sh", "-c", "python -m lakehouse.generate --out data/landing && python -m lakehouse.pipeline"]
