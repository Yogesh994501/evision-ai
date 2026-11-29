FROM python:3.11-slim
WORKDIR /app
COPY wheels /app/wheels
COPY requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir --no-index --find-links=/app/wheels -r /app/requirements.txt
COPY main.py /app/main.py
ENV PYTHONUNBUFFERED=1 SIMULATOR_PORT=8081
EXPOSE 8081
CMD ["python", "main.py"]
