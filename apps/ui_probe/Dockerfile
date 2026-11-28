FROM python:3.11-slim
WORKDIR /app
COPY apps/ui_probe/requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir --default-timeout=180 --retries=10 -r /app/requirements.txt
COPY shared /app/shared
COPY apps/ui_probe/main.py /app/main.py
ENV PYTHONUNBUFFERED=1 UI_PORT=8083
EXPOSE 8083
CMD ["python", "main.py"]
