# FROM python:3.12-slim
# WORKDIR /app

# COPY services/sbdd_generation_service/requirements.txt .
# RUN pip install --no-cache-dir -r requirements.txt

# COPY common ./common
# COPY services/sbdd_generation_service ./sbdd_generation_service

# WORKDIR /app/sbdd_generation_service
# ENV PYTHONPATH=/app
# CMD ["uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8000"]

FROM python:3.12-slim

# Set the working directory to /app
WORKDIR /app

# 1. Install dependencies
COPY services/sbdd_generation_service/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# 2. CRITICAL FIX: Copy code to maintain the 'services' and 'common' structure
# This makes /app/services/sbdd_generation_service/main.py accessible via 'services.sbdd_generation_service.main'
COPY common ./common
COPY services ./services 

# Set the Python path to /app so it can find the top-level 'services' and 'common' directories.
ENV PYTHONPATH=/app

# The CMD is now generic, as it will be overridden by docker-compose's 'command'
CMD ["echo", "Starting service..."]