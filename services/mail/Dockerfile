FROM python:3.12-slim
WORKDIR /app
COPY services/mail/requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt
COPY services/mail/app /app/app
COPY services/api-gateway/hashring.py /app/hashring.py
ENV PYTHONUNBUFFERED=1
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000"]
