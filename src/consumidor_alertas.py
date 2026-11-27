"""import json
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
"""

import json
import os
import sys
 
from kafka import KafkaConsumer
 
BOOTSTRAP = "localhost:9092"
TOPIC = "telemetria-frio"
GRUPO = "grupo-alertas-frio"
UMBRAL_C = -18.0
RUTA_LOG = os.path.join("evidencias", "alertas_detectadas.log")
 
 
def crear_consumidor() -> KafkaConsumer:
    return KafkaConsumer(
        TOPIC,
        bootstrap_servers=BOOTSTRAP,
        group_id=GRUPO,
        auto_offset_reset="earliest",
        enable_auto_commit=False,  # commit manual (at-least-once)
        key_deserializer=lambda k: k.decode("utf-8") if k else None,
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
    )
 
 
def registrar_alerta(fichero, msg, evento) -> None:
    """Escribe la alerta en disco antes de confirmar el offset."""
    linea = (
        f"ALERTA | particion={msg.partition} | offset={msg.offset} | "
        f"vehiculo={evento['vehiculo']} | temp_c={evento['temp_c']} | "
        f"lat={evento['lat']} | lon={evento['lon']} | "
        f"timestamp_iso={evento['timestamp_iso']}\n"
    )
    fichero.write(linea)
    fichero.flush()
    os.fsync(fichero.fileno())  # garantiza que llega a disco antes del commit
 
 
def main() -> None:
    os.makedirs("evidencias", exist_ok=True)
    consumidor = crear_consumidor()
    procesados = 0
    alertas = 0
    print(f"[consumidor] Grupo '{GRUPO}' escuchando '{TOPIC}'. Ctrl+C para salir.")
 
    try:
        with open(RUTA_LOG, "a", encoding="utf-8") as fichero:
            for msg in consumidor:
                evento = msg.value
                temp = evento["temp_c"]
                procesados += 1
 
                print(
                    f"[P{msg.partition}] offset={msg.offset} "
                    f"clave={msg.key} temp={temp} C"
                )
 
                if temp > UMBRAL_C:
                    alertas += 1
                    print(
                        "\n" + "!" * 60 + "\n"
                        f"!!! ALERTA CADENA DE FRIO: {msg.key} a {temp} C "
                        f"(> {UMBRAL_C} C) | P{msg.partition} offset {msg.offset}\n"
                        + "!" * 60 + "\n"
                    )
                    registrar_alerta(fichero, msg, evento)
 
                # Solo tras procesar y guardar: at-least-once
                consumidor.commit()
    except KeyboardInterrupt:
        print("\n[consumidor] Interrupcion recibida (Ctrl+C).")
    finally:
        consumidor.close()
        print(f"[consumidor] Procesados: {procesados} | Alertas: {alertas}")
 
 
if __name__ == "__main__":
    try:
        main()
    except Exception as exc:  # error de conexion, JSON invalido, etc.
        print(f"[consumidor] Error: {exc}", file=sys.stderr)
        sys.exit(1)
