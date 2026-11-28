FROM python:3.11-slim
WORKDIR /app
COPY requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir --default-timeout=180 --retries=10 -r /app/requirements.txt
COPY main.py /app/main.py
ENV PYTHONUNBUFFERED=1 SIMULATOR_PORT=8081
EXPOSE 8081
CMD ["python", "main.py"]
