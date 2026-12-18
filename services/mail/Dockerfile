FROM python:3.12-slim
WORKDIR /app
COPY services/mail/requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt
# Only the modular implementation from main; never copy the DOD app/main.py.
# python -m uvicorn services.mail.api:app --host 127.0.0.1 --port 8082
COPY services/mail/__init__.py services/mail/api.py services/mail/core.py services/mail/service.py services/mail/worker.py services/mail/routing.py services/mail/hashring.py services/mail/outbox.py services/mail/admin.py /app/services/mail/
COPY config/users.json /app/config/users.json
ENV PYTHONUNBUFFERED=1 USERS_FILE=/app/config/users.json
CMD ["uvicorn", "services.mail.api:app", "--host", "0.0.0.0", "--port", "8000"]
