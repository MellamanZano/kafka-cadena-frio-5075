import json
import random
import time
from datetime import datetime, timezone
from kafka import KafkaProducer


TOPIC = "telemetria-frio"
CAMIONES = ["CAM-01", "CAM-02", "CAM-03", "CAM-04"]
TOTAL_EVENTOS = 60
ANOMALIAS_POR_CAMION = 2          # 4 camiones x 2 = 8 anomalías (rango pedido: 6-10)
PAUSA_S = 0.5

# Posición base de cada camión (Sevilla y alrededores)
POSICION_BASE = {
    "CAM-01": (37.3891, -5.9845),
    "CAM-02": (37.4021, -5.9712),
    "CAM-03": (37.3910, -5.9801),
    "CAM-04": (36.9516, -5.8371),
}


indices_anomalos = set()
for pos, _ in enumerate(CAMIONES):
    indices_camion = range(pos, TOTAL_EVENTOS, len(CAMIONES))   # eventos de ese camión
    indices_anomalos.update(random.sample(list(indices_camion), ANOMALIAS_POR_CAMION))


producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    key_serializer=lambda k: k.encode("utf-8"),
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    acks="all"
)

anomalias_emitidas = 0


"""
eventos = [
    {
          "vehiculo": "CAM-01",
          "temp_c": -19.4,
          "lat": 37.3891,
          "lon": -5.9845,
          "timestamp_iso": "2026-11-23T19:30:05z"
    },
    {
          "vehiculo": "CAM-02",
          "temp_c": -18.5,
          "lat": 37.4021,
          "lon": -5.9712,
          "timestamp_iso": "2026-11-23T15:20:00z"
    },
    {
          "vehiculo": "CAM-03",
          "temp_c": -16.8,
          "lat": 37.3910,
          "lon": -5.9801,
          "timestamp_iso": "2026-11-23T20:15:41z"
    },
    {
          "vehiculo": "CAM-04",
          "temp_c": -17.5,
          "lat": 36.9516,
          "lon": -5.8371,
          "timestamp_iso": "2026-11-23T18:20:41z"
    }
]

for e in eventos:
    futuro = producer.send("telemetria-frio", key=e["vehiculo"], value=e)
    meta = futuro.get(timeout=10)
    print(f"Publicado -> Vehiculo={e['vehiculo']} | Particion={meta.partition} | Offset={meta.offset}")
    time.sleep(0.5)
"""

try:
    for i in range(TOTAL_EVENTOS):
        vehiculo = CAMIONES[i % len(CAMIONES)]
        lat0, lon0 = POSICION_BASE[vehiculo]

        if i in indices_anomalos:
            temp = round(random.uniform(-17.5, -14.0), 1)    # anomalía (> -18.0)
        else:
            temp = round(random.uniform(-22.0, -18.5), 1)    # normal (<= -18.0)

        evento = {
            "vehiculo": vehiculo,
            "temp_c": temp,
            "lat": round(lat0 + random.uniform(-0.002, 0.002), 4),
            "lon": round(lon0 + random.uniform(-0.002, 0.002), 4),
            "timestamp_iso": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        }

        meta = producer.send(TOPIC, key=vehiculo, value=evento).get(timeout=10)

        if temp > -18.0:
            anomalias_emitidas += 1

        marca = "  <-- ANOMALIA" if temp > -18.0 else ""
        print(f"[{i + 1:02d}/{TOTAL_EVENTOS}] {vehiculo} | temp={temp:6.1f} °C | "
              f"partición={meta.partition} | offset={meta.offset}{marca}")

        time.sleep(PAUSA_S)
finally:
    producer.flush()
    producer.close()

print(f"\nResumen: {TOTAL_EVENTOS} eventos enviados | anomalías emitidas = {anomalias_emitidas}")
