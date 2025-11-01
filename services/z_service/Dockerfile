FROM python:3.12-slim
WORKDIR /app

COPY services/z_service/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY common ./common
COPY services/z_service ./z_service

WORKDIR /app/z_service
ENV PYTHONPATH=/app
CMD ["uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8000"]
