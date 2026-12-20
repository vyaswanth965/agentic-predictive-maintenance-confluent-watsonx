## Bridge consumer: Kafka equipment-alerts -> watsonx Orchestrate triage agent.
##
## Code Engine Applications must serve HTTP on $PORT, so alert_consumer.run()
## starts a tiny /healthz listener in a daemon thread when BRIDGE_HEALTHZ_PORT
## is set. The consumer poll loop runs in the foreground.
##
##   Build context:  usecases/maintenance/
##   Dockerfile:     lab/app/docker/bridge.Dockerfile
FROM python:3.12-slim

WORKDIR /app

RUN apt-get update && apt-get install -y --no-install-recommends gcc \
    && rm -rf /var/lib/apt/lists/*

COPY lab/app/requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir --upgrade pip && \
    pip install --no-cache-dir -r /app/requirements.txt

COPY lab/app/simulator/ /app/simulator/

ENV PYTHONUNBUFFERED=1 \
    PORT=8080 \
    BRIDGE_HEALTHZ_PORT=8080

EXPOSE 8080

CMD ["python", "-m", "simulator.alert_consumer"]
