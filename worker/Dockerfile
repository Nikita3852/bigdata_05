FROM python:3.12-slim
WORKDIR /app
RUN pip install --no-cache-dir kafka-python-ng==2.2.3 redis==5.2.1 prometheus-client==0.26.0
COPY stream_worker.py .
EXPOSE 8001
CMD ["python", "stream_worker.py"]
