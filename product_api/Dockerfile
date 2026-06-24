FROM python:3.13-slim

WORKDIR /app
RUN pip install --no-cache-dir fastapi uvicorn
COPY main.py /app/main.py
COPY products.csv /app/products.csv

CMD ["uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8000"]
