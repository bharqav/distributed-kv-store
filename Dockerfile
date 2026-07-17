FROM python:3.11-slim

LABEL org.opencontainers.image.title="DKVS Storage Node / Coordinator"
LABEL org.opencontainers.image.description="Distributed Key-Value Store with Raft consensus"
LABEL org.opencontainers.image.licenses="MIT"

WORKDIR /app

# Install package (and entrypoints) before copying source for better layer caching.
COPY pyproject.toml README.md ./
COPY src ./src
RUN pip install --no-cache-dir -e .

ENV PYTHONUNBUFFERED=1
EXPOSE 5001 5002 5003 7000

CMD ["python", "-c", "print('Use: docker compose up to launch the cluster')"]
