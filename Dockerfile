# NOT BUILT OR RUN in the sandbox (no Docker daemon available). Written to show the packaging intent.
FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY sync ./sync
COPY schema.sql .
CMD ["python", "-m", "sync.relay"]
