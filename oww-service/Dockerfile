FROM python:3.11-slim

RUN apt-get update && apt-get install -y --no-install-recommends curl && rm -rf /var/lib/apt/lists/*
RUN pip install --no-cache-dir openwakeword onnxruntime "fastapi" "uvicorn[standard]" pydantic

# Pre-download all pretrained models at build time
RUN python -c "import openwakeword; openwakeword.utils.download_models()"

COPY app.py /app/app.py
WORKDIR /app

EXPOSE 9000
CMD ["uvicorn", "app:app", "--host", "0.0.0.0", "--port", "9000"]
