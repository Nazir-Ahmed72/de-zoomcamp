FROM python:3.14-slim

WORKDIR /app

# Install dependencies first, so this layer is cached when only ingest.py changes
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY ingest.py .

ENTRYPOINT ["python", "ingest.py"]
