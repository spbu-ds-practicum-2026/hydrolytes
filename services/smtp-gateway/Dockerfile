FROM python:3.12-slim
WORKDIR /app
COPY services/smtp-gateway/requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt
# Раскладка как в репозитории: smtp_gateway.py и services/mail/core.py
# вычисляют PROJECT_ROOT = Path(__file__).parents[2], поэтому копируем
# файлы по их «родным» путям, а не плоско в /app.
COPY services/smtp-gateway/smtp_gateway.py services/smtp-gateway/smtp_stub.py /app/services/smtp-gateway/
COPY services/mail/__init__.py services/mail/core.py /app/services/mail/
COPY config/users.json /app/config/users.json
ENV PYTHONUNBUFFERED=1 USERS_FILE=/app/config/users.json
CMD ["python", "-u", "/app/services/smtp-gateway/smtp_gateway.py"]
