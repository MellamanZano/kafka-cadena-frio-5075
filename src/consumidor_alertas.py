import json
from kafka import KafkaConsumer

consumer = KafkaConsumer(
    "telemetria-frio",
    bootstrap_servers="localhost:9092",
    group_id="grupo-alertas-frio",
    auto_offset_reset="earliest",
    enable_auto_commit=False,
    key_deserializer=lambda k: k.decode("utf-8") if k else None,
    value_deserializer=lambda v: json.loads(v.decode("utf-8"))
)

print("Escuchando telemetria de cadena frio...")

for mensaje in consumer :
    datos = mensaje.value
    alerta = " [ALERTA DE ROTURA DE FRIO!]" if datos["temp_c"] > -18.0 else "" print(f"Recibido -> Particion={mensaje.partition} | Offset={mensaje.offset} | " f"Vehiculo={}")
