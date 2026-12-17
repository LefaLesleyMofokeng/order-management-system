FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY . .

# Run as a normal user, not as root
RUN useradd --create-home --uid 1000 app
USER app

CMD ["uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8000"]

