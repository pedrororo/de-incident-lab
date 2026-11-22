# Small Python image for the producer / consumer / query tools (~250 MB).
FROM python:3.11-slim
WORKDIR /lab
COPY requirements-runtime.txt /tmp/req.txt
RUN pip install --no-cache-dir -r /tmp/req.txt duckdb==1.1.3
# pre-install DuckDB httpfs so `make query` works offline and as a non-root user
RUN python -c "import duckdb; c = duckdb.connect(); c.execute(\"SET extension_directory='/opt/duckdb_ext'\"); c.execute('INSTALL httpfs')" \
    && chmod -R a+rX /opt/duckdb_ext
ENV PYTHONPATH=/lab/src PYTHONUNBUFFERED=1 HOME=/tmp
CMD ["python", "-m", "incident_lab.cli", "list"]
