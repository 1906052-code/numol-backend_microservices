FROM python:3.12-slim
WORKDIR /app

COPY services/sbdd_service/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY common ./common
COPY services/sbdd_service ./sbdd_service

WORKDIR /app/sbdd_service
ENV PYTHONPATH=/app
CMD ["uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8000"]
