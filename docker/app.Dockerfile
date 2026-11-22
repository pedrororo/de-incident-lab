# Small Python image for the producer / consumer / query tools (~250 MB).
FROM python:3.11-slim
WORKDIR /lab
COPY requirements-runtime.txt /tmp/req.txt
RUN pip install --no-cache-dir -r /tmp/req.txt duckdb==1.1.3
ENV PYTHONPATH=/lab/src PYTHONUNBUFFERED=1
CMD ["python", "-m", "incident_lab.cli", "list"]
