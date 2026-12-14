FROM python:3.11.17-slim
WORKDIR /app
ENV PYTHONUNBUFFERED=1
RUN pip install --no-cache-dir psycopg2-binary==2.9.13
COPY server.py .
COPY static/ ./static/
EXPOSE 8090
CMD ["python", "server.py"]
