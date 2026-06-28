FROM python:3.11-slim

WORKDIR /app
COPY hash_ring.py hlc.py metrics_export.py raft_kv.py coordinator.py cli.py wal.py dkvs_log.py http_support.py ./

ENV PYTHONUNBUFFERED=1
EXPOSE 5001 5002 5003 7000

# Default overridden by docker-compose per service
CMD ["python", "-c", "print('Use docker-compose to run n1/n2/n3/coordinator')"]
