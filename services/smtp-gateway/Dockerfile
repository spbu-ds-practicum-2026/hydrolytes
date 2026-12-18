FROM python:3.12-slim
WORKDIR /app
COPY services/smtp-gateway/requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt
COPY services/smtp-gateway/app /app/app
ENV PYTHONUNBUFFERED=1
CMD ["python", "-u", "/app/app/main.py"]
