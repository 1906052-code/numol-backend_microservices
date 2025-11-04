FROM python:3.12-slim
WORKDIR /app

COPY services/x_service/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY common ./common
COPY services/x_service ./x_service

WORKDIR /app/x_service
ENV PYTHONPATH=/app
CMD ["uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8000"]
