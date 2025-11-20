FROM python:3.12-slim
WORKDIR /app

COPY services/sbdd_service/requirements.txt .

# --- START: Cache Buster Layer ---
RUN echo "Forcing build at $(date +%Y%m%d%H%M%S)"
# --- END: Cache Buster Layer ---

RUN pip install --no-cache-dir -r requirements.txt

COPY common ./common
COPY services/sbdd_service ./sbdd_service

WORKDIR /app/sbdd_service
ENV PYTHONPATH=/app
CMD ["uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8000"]