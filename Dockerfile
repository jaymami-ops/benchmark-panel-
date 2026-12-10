# Panel de estado de sólo lectura para Render Free (New → Web Service → Docker → Free).
# Sólo contiene el panel: sin motor, sin claves de firma, sin dependencias externas.
# Escucha en 0.0.0.0:$PORT. Variable obligatoria en Render: BENCHMARK_RELAY_TOKEN.
FROM python:3.12-slim
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
WORKDIR /app
COPY benchmark/__init__.py benchmark/status_relay.py benchmark/watchdog.py ./benchmark/
RUN useradd -r -u 10001 panel
USER panel
CMD ["python", "-m", "benchmark.status_relay"]
