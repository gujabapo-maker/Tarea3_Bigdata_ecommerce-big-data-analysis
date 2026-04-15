#Análisis de Comportamiento de Usuarios en E-commerce

##Tarea 3 de Bigdata


| Campo | Información |
|-------|-------------|
| **Nombre del estudiante** | [Gustavo Jabier Barrios Polo] |
| **Curso** | Big Data - Código: 202016911 |
| **Universidad** | Universidad Nacional Abierta y a Distancia - UNAD |
| **Tarea** | Tarea 3 - Procesamiento de Datos con Apache Spark |
| **Fecha** | Abril 2026 |

---

## Descripción del Proyecto

Este proyecto implementa una solución completa de **Big Data** para analizar el comportamiento de usuarios en una tienda en línea. Se utilizan dos enfoques de procesamiento:

### 1. Procesamiento Batch (por lotes)
- **Tecnología:** Apache Spark (DataFrames)
- **Objetivo:** Limpiar, transformar y analizar 8,000 registros de usuarios
- **Resultados:** Tasas de conversión por dispositivo, correlaciones entre variables

### 2. Procesamiento en Tiempo Real (Streaming)
- **Tecnología:** Apache Kafka + Spark Streaming
- **Objetivo:** Simular la llegada de datos en tiempo real y analizarlos en ventanas de 1 minuto
- **Resultados:** Detección de fluctuaciones en la conversión por dispositivo

---

## Conjunto de Datos

| Característica | Descripción |
|----------------|-------------|
| **Nombre del archivo** | `ecommerce_user_behavior_8000.csv` |
| **Número de registros** | 8,000 usuarios anónimos |
| **Formato** | CSV con cabecera |
| **Fuente** | Datos propios / simulación académica |

### Variables principales:

| Variable | Tipo | Descripción |
|----------|------|-------------|
| `user_id` | Numérico | Identificador único del usuario |
| `age` | Numérico | Edad del usuario |
| `gender` | Categórico | Masculino / Femenino |
| `device_type` | Categórico | Desktop, Mobile, Tablet |
| `time_on_site` | Numérico | Tiempo en el sitio (segundos) |
| `pages_viewed` | Numérico | Número de páginas vistas |
| `cart_items` | Numérico | Cantidad de productos agregados al carrito |
| `purchase` | Binario | 1 = Realizó compra, 0 = No compró |

---

## Estructura del Proyecto

bigdata-ecommerce-analysis/
│
├── batch_processing.py
│ └── Limpieza, transformación y análisis batch con Spark
│
├── kafka_producer1.py
│ └── Productor Kafka: lee el CSV y envía datos al topic
│
├── spark_streaming_consumer1.py
│ └── Versión 1: Promedio de items en carrito por dispositivo
│
├── spark_streaming_consumer2.py
│ └── Versión 2: Tasa de conversión por dispositivo
│
├── spark_streaming_consumer3.py
│ └── Versión 3: Análisis con ventanas de 1 minuto
│
└── README.md
└── Este archivo (documentación del proyecto)

---

## ⚙️ Requisitos Previos

| Requisito | Descripción |
|-----------|-------------|
| **Máquina virtual** | Con Hadoop y Spark instalados (configurada en actividades anteriores) |
| **Apache Kafka** | Instalado en `/opt/Kafka` |
| **Python 3** | Con la librería `kafka-python` instalada |
| **Git** | Para clonar el repositorio |

### Instalar librería de Kafka para Python:
```bash
pip install kafka-python

## Instrucciones de Ejecución

-- Paso 1: Iniciar ZooKeeper
sudo /opt/Kafka/bin/zookeeper-server-start.sh /opt/Kafka/config/zookeeper.properties &

-- Paso 2: Iniciar Kafka Broker
sudo /opt/Kafka/bin/kafka-server-start.sh /opt/Kafka/config/server.properties &

-- Paso 3: Crear el topic de Kafka
/opt/Kafka/bin/kafka-topics.sh --create --bootstrap-server localhost:9092 --replication-factor 1 --partitions 1 --topic ecommerce_events

-- Paso 4: Ejecutar el análisis batch
python3 batch_processing.py

--Paso 5: Ejecutar el productor Kafka (en una terminal)
python3 kafka_producer1.py

--Paso 6: Ejecutar el consumidor Spark Streaming (en otra terminal)
spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 spark_streaming_consumer3.py


