FROM python:3.12-slim
WORKDIR /app
RUN apt-get update && apt-get install -y gcc && rm -rf /var/lib/apt/lists/*
COPY common ./common
COPY matching/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY matching/main.py .
CMD ["uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8000"]
