FROM python:3.12-slim
ENV PYTHONUNBUFFERED=1
RUN pip install --no-cache-dir apache-iggy==0.10.0
WORKDIR /app
COPY *.py ./
