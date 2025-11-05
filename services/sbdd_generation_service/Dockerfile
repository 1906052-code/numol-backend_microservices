FROM python:3.12-slim
WORKDIR /app

COPY services/sbdd_generation_service/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY common ./common
COPY services/sbdd_generation_service ./sbdd_generation_service

WORKDIR /app/sbdd_generation_service
ENV PYTHONPATH=/app
CMD ["uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8000"]
