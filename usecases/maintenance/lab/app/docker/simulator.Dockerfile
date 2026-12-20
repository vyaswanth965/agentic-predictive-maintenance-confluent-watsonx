## Sensor simulator + HTTP control plane.
##   Build context:  usecases/maintenance/
##   Dockerfile:     lab/app/docker/simulator.Dockerfile
FROM python:3.12-slim

WORKDIR /app

RUN apt-get update && apt-get install -y --no-install-recommends gcc \
    && rm -rf /var/lib/apt/lists/*

COPY lab/app/requirements.txt /app/requirements.txt
# Simulator only needs a subset — but reusing the app requirements keeps the
# image simple and compatible. Drop streamlit/pandas to shrink later.
RUN pip install --no-cache-dir --upgrade pip && \
    pip install --no-cache-dir -r /app/requirements.txt

COPY lab/app/simulator/ /app/simulator/

ENV PYTHONUNBUFFERED=1 \
    PORT=8080 \
    SIMULATOR_CONTROL_BIND=0.0.0.0 \
    SIMULATOR_CONTROL_PORT=8080

# CE routes external traffic to the one exposed port; control server listens
# on $PORT, producer thread runs in background.
EXPOSE 8080

CMD ["python", "-m", "simulator.control_server"]
