# Streaming Project — Final Project Part II
**Big Data Engineering | ITESO**

Pipeline de Structured Streaming con PySpark, Kafka y MongoDB para procesar
órdenes de e-commerce en tiempo real.

---

## Arquitectura

```
[kafka_producer.py]
  Genera órdenes sintéticas
  (mismo schema que batch pipeline)
          |
          | JSON @ localhost:9092
          v
[Kafka — topic: ecommerce-orders]
          |
          | readStream — kafka:9093
          v
[PySpark Structured Streaming — spark_consumer.ipynb]
  - Parse JSON con schema explícito
  - Watermark de 2 minutos sobre event_timestamp
  - Columnas derivadas: net_revenue, revenue_tier, discount_level
  - Agregación en ventana de 1 minuto por región y categoría
  - foreachBatch → mongodb_sink.py
          |
          v
[MongoDB — ecommerce_streaming.windowed_revenue]
          |
          v
[Validación: aggregation pipeline]
```

---

## Distribución de tareas

### Saul — Kafka Producer `✅ LISTO`
**Archivo:** `streaming_project/kafka_producer.py`

Genera eventos de órdenes sintéticas con el mismo schema del proyecto batch
y los publica en el topic `ecommerce-orders` a una tasa configurable.

---

### Santiago — PySpark Consumer `⬜ PENDIENTE`
**Archivo:** `spark/notebooks/streaming_project/spark_consumer.ipynb`

Notebook de PySpark Structured Streaming que debe implementar:

- [ ] Crear SparkSession con el conector de Kafka
- [ ] `readStream` del topic `ecommerce-orders`
- [ ] Parsear el valor binario de Kafka a JSON con schema explícito
- [ ] Columna `net_revenue = quantity * unit_price * (1 - discount)`
- [ ] Columna `revenue_tier` (LOW / MEDIUM / HIGH)
- [ ] Columna `discount_level` (NO_DISCOUNT / LOW / MID / HIGH)
- [ ] `.withWatermark("event_timestamp", "2 minutes")`
- [ ] `groupBy(window("event_timestamp", "1 minute"), "region", "category")`
- [ ] `.agg(count, sum net_revenue, avg net_revenue)`
- [ ] `writeStream.foreachBatch(persist_to_mongo)` con checkpoint

**Schema del DataFrame de entrada:**
```
order_id        int
customer_id     int
product_id      int
order_date      string
year            string
month           string
category        string
region          string
quantity        int
unit_price      double
discount        double
total_amount    double
payment_method  string
status          string
shipping_days   int
is_returned     boolean
warehouse_id    int
coupon_code     string
device_type     string
referral_source string
event_timestamp timestamp
```

---

### Rober — MongoDB Sink `⬜ PENDIENTE`
**Archivo:** `streaming_project/mongodb_sink.py`

Módulo con la función `persist_to_mongo` que usa `foreachBatch` para hacer
upsert de cada micro-batch en MongoDB.

- [ ] Configurar `mongo-spark-connector_2.13:10.5.0`
- [ ] Función `persist_to_mongo(batch_df, batch_id)` con escritura en append
- [ ] Base de datos: `ecommerce_streaming`, colección: `windowed_revenue`
- [ ] Query de validación: aggregation pipeline top 3 regiones por revenue

**Schema del documento en MongoDB:**
```json
{
  "window": { "start": ISODate, "end": ISODate },
  "region": "Jalisco",
  "category": "Electronics",
  "order_count": 42,
  "total_revenue": 125400.50,
  "avg_order_value": 2985.72
}
```

**Query de validación:**
```javascript
db.windowed_revenue.aggregate([
  { $group: {
      _id: "$region",
      total_revenue: { $sum: "$total_revenue" },
      total_orders:  { $sum: "$order_count" }
  }},
  { $sort: { total_revenue: -1 } },
  { $limit: 3 }
])
```

---

### Los tres — Documento PDF `⬜ PENDIENTE`

- [ ] Sección 1: Introducción (diagrama de arquitectura + justificación MongoDB)
- [ ] Sección 2: Producer (descripción + link al PR)
- [ ] Sección 3: Consumer (descripción del pipeline)
- [ ] Sección 4: Data Persistence (schema + screenshot de MongoDB)
- [ ] Sección 5: Demo en vivo

---

## Cómo correr el proyecto

> Los contenedores deben estar corriendo antes de cualquier paso.
> Si no lo están, ver la sección **Levantar contenedores** al final.

### 1. Correr el Producer

Abre una terminal en la raíz del repo:

```bash
cd streaming_project
python3 kafka_producer.py
```

Opciones útiles:

```bash
python3 kafka_producer.py --rate 5          # más rápido para la demo
python3 kafka_producer.py --records 100     # parar después de N mensajes
python3 kafka_producer.py --broker kafka:9093  # si corres desde dentro del contenedor
```

Validar que los mensajes llegan a Kafka:

```bash
docker exec kafka-kafka-1 \
  /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka:9093 \
  --topic ecommerce-orders \
  --from-beginning --max-messages 5 2>/dev/null
```

Contar mensajes en el topic:

```bash
docker exec kafka-kafka-1 \
  /opt/kafka/bin/kafka-run-class.sh kafka.tools.GetOffsetShell \
  --broker-list kafka:9093 \
  --topic ecommerce-orders 2>/dev/null
```

---

### 2. Correr el Consumer

Abrir el notebook en [http://localhost:8888](http://localhost:8888) y ejecutar:

```
spark/notebooks/streaming_project/spark_consumer.ipynb
```

---

### 3. Validar MongoDB

Una vez que el consumer esté corriendo y haya procesado al menos un micro-batch:

```bash
docker exec -it <mongodb-container> mongosh \
  "mongodb://root:example@localhost:27017" \
  --eval "db.getSiblingDB('ecommerce_streaming').windowed_revenue.find().limit(3).pretty()"
```

---

## Levantar contenedores

Si los contenedores no están corriendo, el orden importa porque Kafka
depende de la red que crea el Spark cluster:

```bash
# 1ro — Spark cluster (crea la red Docker compartida)
cd infra/spark-cluster
docker compose up -d

# 2do — Kafka
cd ../kafka
docker compose up -d
```

Verificar que todo está arriba:

```bash
docker ps --format "table {{.Names}}\t{{.Status}}"
```

Crear el topic la primera vez (ya fue creado, solo si se recrean los contenedores):

```bash
docker exec kafka-kafka-1 \
  /opt/kafka/bin/kafka-topics.sh \
  --create --zookeeper zookeeper:2181 \
  --replication-factor 1 --partitions 1 \
  --topic ecommerce-orders
```
