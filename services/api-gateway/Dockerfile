FROM python:3.12-slim
WORKDIR /app
COPY services/api-gateway/requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt
COPY services/api-gateway/app /app/app
COPY services/web-client/public /app/public
COPY config/users.json /app/public/users.json
ENV PYTHONUNBUFFERED=1
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8081"]
