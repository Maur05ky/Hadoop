# Evaluación Final Big Data - Forma B

## Identificación

- Estudiante: Mauricio Andres Galaz Morales
- Institución: INACAP
- Asignatura: Big Data
- Usuario GitHub: Maur05ky

## Fuente de datos

https://api.citybik.es/gbfs/2/bicing/station_status.json

## Tecnologías utilizadas

- AWS EC2 y Ubuntu
- Docker y Hadoop
- Apache Kafka
- Apache Spark
- Python
- Google Sheets
- Google Looker Studio

## Configuración Kafka

- Tópico: bicing_abastecimiento_Maur05ky
- Particiones: 3
- Factor de replicación: 1
- Clave: station_id
- Intervalo de consulta: 30 segundos

## Ejecución

Instalar las dependencias Python:

    pip install requests kafka-python

Ejecutar el productor:

    python3 productor_citybikes.py

Copiar el programa Spark al contenedor:

    sudo docker cp procesamiento_spark.py spark-master:/tmp/procesamiento_spark.py

Ejecutar Spark Structured Streaming:

    sudo docker exec -it spark-master /spark/bin/spark-submit --master local[2] --packages org.apache.spark:spark-sql-kafka-0-10_2.11:2.4.0 /tmp/procesamiento_spark.py streaming

Detener el productor y esperar que Spark procese
los eventos pendientes. Detener el streaming.

Calcular los indicadores:

    sudo docker exec spark-master /spark/bin/spark-submit --master local[2] --conf spark.sql.shuffle.partitions=4 /tmp/procesamiento_spark.py indicadores

Recuperar el JSON:

    sudo docker exec spark-master bash -lc 'cat /tmp/bicing_indicadores_Maur05ky/part-*.json' > resultados/indicadores.json

## Resultados obtenidos

Corte analítico: 2026-12-03 18:47:37 UTC.

| Indicador | Resultado |
|---|---:|
| Observaciones procesadas | 8205 |
| Total de estaciones | 547 |
| Estaciones sin bicicletas | 74 |
| Estaciones con bicicletas | 473 |
| Porcentaje sin bicicletas | 13.53 % |

Los indicadores fueron calculados mediante Apache
Spark y validados antes de su visualización.

## Dashboard público

[Visualizar dashboard Bicing Barcelona](https://datastudio.google.com/reporting/8259bd2a-c18f-4ba2-9562-d12befd85414/page/NqvEG)

## Evidencias

- evidencias/kafka.png
- evidencias/spark.png

## Resultados JSON

- resultados/indicadores.json
