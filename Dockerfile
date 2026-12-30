FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY tn_sync.py .
CMD ["python", "tn_sync.py"]
