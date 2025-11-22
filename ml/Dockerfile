FROM python:3.10-slim

WORKDIR /app

# Install dependencies
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Copy scripts
COPY scripts/ /app/scripts/

# Create directories
RUN mkdir -p /app/models /app/data

# Copy environment config (optional)
COPY .env /app/.env

# Default command
CMD ["python", "/app/scripts/predict_service.py"]
