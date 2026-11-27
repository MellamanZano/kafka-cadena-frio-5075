# kafka-cadena-frio-5074

Laboratorio (AEE) del Módulo 5074 – Sistemas de Big Data: migración de ingestión batch (Hadoop/HDFS) a event streaming con Apache Kafka 4.0 (KRaft) para FríoSur Logística S. L.

**Autor:** Zanoni Garcia
**Curso:** Especialización en Inteligencia Artificial y Big Data

## 1. Descripción

Prototipo que desacopla la ingestión de telemetría de una flota frigorífica:

- **Kafka 4.0 en modo KRaft** (sin ZooKeeper) desplegado con Docker Compose.
- **Productor** (`src/productor_frio.py`): publica 60 eventos JSON (15 por camión, CAM-01 a CAM-04, en orden rotatorio) con una pausa de 0,5 s. Usa `vehiculo` como clave de partición y `acks="all"`. Inyecta exactamente 8 anomalías (2 por camión, en posiciones aleatorias) con `temp_c` entre -17,5 y -14,0 °C; las lecturas normales van de -22,0 a -18,5 °C. Al final imprime el total de anomalías emitidas.
- **Consumidor** (`src/consumidor_alertas.py`): Consumer Group `grupo-alertas-frio`, commit manual de offsets (at-least-once) y registro de alertas cuando `temp_c > -18.0`.

## 2. Estructura del repositorio

```
kafka-cadena-frio-5074/
├── docker-compose.yml
├── requirements.txt
├── README.md
├── src/
│   ├── productor_frio.py
│   └── consumidor_alertas.py
└── evidencias/
    ├── Evidencia E1.png
    ├── E2_productor_salida.txt
    ├── Evidencia E2 cap.png
    ├── Evidencia3-A.png
    ├── Evidencia3-B.png
    └── alertas_detectadas.log
```

## 3. Requisitos

- Docker Desktop (o Docker Engine + Compose v2)
- Python 3.10 o superior
- Git

## 4. Cómo reproducir el entorno

### 4.1 Levantar Kafka

El `docker-compose.yml` usa la imagen `apache/kafka:4.0.0` (contenedor `kafka-kraft-5075`) en modo KRaft combinado (`broker,controller`), con un único listener `PLAINTEXT://localhost:9092` expuesto al anfitrión y el controlador en el puerto 9093:

```yaml
services:
  kafka:
    image: apache/kafka:4.0.0
    container_name: kafka-kraft-5075
    ports:
      - "9092:9092"
    environment:
      KAFKA_NODE_ID: 1
      KAFKA_PROCESS_ROLES: broker,controller
      KAFKA_LISTENERS: PLAINTEXT://:9092,CONTROLLER://:9093
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://localhost:9092
      KAFKA_CONTROLLER_LISTENER_NAMES: CONTROLLER
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT
      KAFKA_CONTROLLER_QUORUM_VOTERS: 1@localhost:9093
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
      KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: 1
      KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: 1
      KAFKA_NUM_PARTITIONS: 3
```

`KAFKA_NUM_PARTITIONS: 3` fija 3 particiones por defecto para topics autocreados, aunque el topic se crea igualmente de forma explícita en el paso siguiente. Todos los factores de replicación son 1 porque hay un único broker.

```bash
docker compose up -d
docker logs kafka-kraft-5075
```

Comprueba en los logs que el broker arranca sin errores.

### 4.2 Crear el topic (3 particiones)

```bash
docker exec -it kafka-kraft-5075 /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic telemetria-frio --partitions 3 --replication-factor 1
docker exec -it kafka-kraft-5075 /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic telemetria-frio
```

La salida del `--describe` se guarda como evidencia **E1**.

### 4.3 Entorno Python

```bash
python3 -m venv venv
source venv/bin/activate          # Windows: venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

### 4.4 Ejecutar la prueba

1. Terminales 1 y 2: `python src/consumidor_alertas.py` (consumidores A y B).
2. Terminal 3: inspeccionar el grupo (evidencia **E3-A**):
   ```bash
   docker exec -it kafka-kraft-5075 /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group grupo-alertas-frio
   ```
3. Terminal 3: `python src/productor_frio.py` (salida como evidencia **E2**).
4. Con unos 25 a 30 mensajes enviados, detener un consumidor con `Ctrl + C`.
5. Al terminar el productor, repetir el `--describe` del grupo (evidencia **E3-B**).
6. Contrastar el nº de líneas de `evidencias/alertas_detectadas.log` con las anomalías que imprime el productor (evidencia **E4**).

## 5. Resultados y evidencias

| Evidencia | Fichero | Qué demuestra |
|---|---|---|
| E1 | `evidencias/Evidencia E1.png` | Topic con 3 particiones, líder y réplicas |
| E2 | `evidencias/E2_productor_salida.txt` y `evidencias/Evidencia E2 cap.png` | Cada camión cae siempre en la misma partición; resumen de anomalías |
| E3-A | `evidencias/Evidencia3-A.png` | Reparto de las 3 particiones entre 2 consumidores |
| E3-B | `evidencias/Evidencia3-B.png` | Un único consumidor con las 3 particiones, LAG = 0 |
| E4 | `evidencias/alertas_detectadas.log` | Alertas registradas frente a anomalías emitidas |

**Interpretación de E3** _(completa con tus datos reales)_:

- `CURRENT-OFFSET`: último offset confirmado por el grupo en cada partición.
- `LOG-END-OFFSET`: último offset escrito en la partición.
- `LAG` = `LOG-END-OFFSET` − `CURRENT-OFFSET`. Un LAG de 0 indica que el grupo ha consumido y confirmado todo.
- Resultado obtenido: _[describe qué consumidor tenía qué particiones antes y después, y el LAG final]_.

**Integridad (E4):** el productor está configurado para emitir 8 anomalías (2 por camión). Anomalías emitidas según el resumen final = _[N]_; alertas registradas en el log = _[N]_.
Al ser at-least-once, si el consumidor cae tras escribir la alerta y antes del commit, el mensaje se reprocesa y puede duplicarse la línea. El log guarda partición y offset, lo que permite contar alertas únicas.

## 6. Análisis arquitectónico

**1. HDFS frente a Kafka: Small Files Problem.**
El NameNode de HDFS mantiene en memoria los metadatos de cada fichero y de cada bloque, por lo que miles de CSV diminutos al día aumentan su carga sin aportar volumen útil [2]. En Kafka el evento no es un fichero: cada partición es un log de solo escritura (append-only) dividido en segmentos de gran tamaño, y los mensajes se añaden de forma secuencial a ese segmento [1]. El número de ficheros depende de particiones y segmentos, no del número de eventos, así que la flota puede emitir una lectura por minuto sin generar un fichero por lectura. Además, la alerta se evalúa al recibir el evento, sin esperar a un proceso batch.

**2. Claves y paralelismo.**
Kafka solo garantiza orden dentro de una partición [1]. Con `key=vehiculo`, el particionador asigna siempre el mismo camión a la misma partición y se conserva su orden cronológico. Sin clave, los mensajes se reparten entre las particiones sin criterio por vehículo, de modo que las lecturas de un mismo camión pueden acabar en particiones distintas y ser consumidas por instancias distintas. Se perdería la garantía de orden por vehículo. Respecto a una 4.ª instancia en el grupo con 3 particiones: dentro de un grupo, cada partición se asigna como máximo a un consumidor, por lo que la cuarta quedaría **inactiva**. Sirve como reserva en caliente: si otra instancia cae, se produce un reequilibrio y asume sus particiones. Para escalar más allá de 3 consumidores habría que aumentar las particiones.

**3. Puente hacia Spark: listeners.**
En el compose actual el único listener se anuncia como `localhost:9092`. Un contenedor de Spark en la misma red Docker no puede usarlo, porque ahí `localhost` es el propio contenedor de Spark y no el broker. El cambio consiste en definir dos listeners: uno interno anunciado como `kafka:9092` (nombre del servicio en la red Docker) y otro externo anunciado como `localhost:9092`. Como no pueden escuchar ambos en el mismo puerto dentro del contenedor, el externo escucha en el 9094 y se publica en el 9092 del anfitrión. Habría que modificar estas líneas del servicio `kafka`:

```yaml
ports:
  - "9092:9094"
environment:
  KAFKA_LISTENERS: INTERNAL://:9092,EXTERNAL://:9094,CONTROLLER://:9093
  KAFKA_ADVERTISED_LISTENERS: INTERNAL://kafka:9092,EXTERNAL://localhost:9092
  KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: INTERNAL:PLAINTEXT,EXTERNAL:PLAINTEXT,CONTROLLER:PLAINTEXT
  KAFKA_INTER_BROKER_LISTENER_NAME: INTERNAL
```

`KAFKA_CONTROLLER_LISTENER_NAMES` y `KAFKA_CONTROLLER_QUORUM_VOTERS` no cambian. Los scripts Python del anfitrión siguen usando `localhost:9092`, y Spark usaría `kafka:9092`.

## 7. Referencias

[1] Apache Software Foundation, "Apache Kafka Documentation," *Apache Kafka*. [En línea]. Disponible en: https://kafka.apache.org/documentation/

[2] Apache Software Foundation, "HDFS Architecture Guide," *Apache Hadoop Documentation*. [En línea]. Disponible en: https://hadoop.apache.org/docs/stable/hadoop-project-dist/hadoop-hdfs/HdfsDesign.html
