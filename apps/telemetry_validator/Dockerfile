FROM python:3.11-slim
WORKDIR /app
COPY scripts/wheels /app/wheels
COPY apps/telemetry_validator/requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir --no-index --find-links=/app/wheels -r /app/requirements.txt
COPY shared /app/shared
COPY apps/telemetry_validator/main.py /app/main.py
ENV PYTHONUNBUFFERED=1 VALIDATOR_PORT=8082
EXPOSE 8082
CMD ["python", "main.py"]
