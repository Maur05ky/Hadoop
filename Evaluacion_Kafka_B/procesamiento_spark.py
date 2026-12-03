import sys
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, LongType
)

TOPICO = "bicing_abastecimiento_Maur05ky"
DATOS = "/tmp/bicing_datos_Maur05ky"
CHECKPOINT = "/tmp/checkpoint_bicing_Maur05ky"
RESULTADO = "/tmp/bicing_indicadores_Maur05ky"

spark = SparkSession.builder \
    .master("local[2]") \
    .appName("Evaluacion_Kafka_B_Maur05ky") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")
spark.conf.set("spark.sql.session.timeZone", "UTC")

esquema = StructType([
    StructField("station_id", StringType()),
    StructField("num_bikes_available", LongType()),
    StructField("num_docks_available", LongType()),
    StructField("last_reported", LongType())
])

modo = sys.argv[1] if len(sys.argv) > 1 else "streaming"

if modo == "streaming":
    entrada = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", "kafka:9092") \
        .option("subscribe", TOPICO) \
        .option("startingOffsets", "earliest") \
        .load()

    estaciones = entrada.select(
        F.from_json(
            F.col("value").cast("string"), esquema
        ).alias("datos"),
        F.col("partition"),
        F.col("offset")
    ).select("datos.*", "partition", "offset")

    validas = estaciones.filter(
        F.col("station_id").isNotNull() &
        F.col("last_reported").isNotNull() &
        (F.col("num_bikes_available") >= 0)
    )

    print("=== SPARK STRUCTURED STREAMING ===")
    print("Topico: " + TOPICO)
    print("Checkpoint: " + CHECKPOINT)

    consulta = validas.writeStream \
        .format("json") \
        .outputMode("append") \
        .option("path", DATOS) \
        .option("checkpointLocation", CHECKPOINT) \
        .start()

    try:
        import time
        ultimo_lote = None

        while consulta.isActive:
            progreso = consulta.lastProgress

            if progreso and progreso["batchId"] != ultimo_lote:
                ultimo_lote = progreso["batchId"]
                print("STREAMING | Fecha={} | Lote={} | Eventos={}".format(
                    progreso["timestamp"],
                    progreso["batchId"],
                    progreso["numInputRows"]
                ))
                sys.stdout.flush()

            time.sleep(2)

    finally:
        consulta.stop()

elif modo == "indicadores":
    print("=== CALCULO ANALITICO FORMA B ===")

    datos = spark.read.json(DATOS)

    ventana = Window.partitionBy("station_id").orderBy(
        F.col("last_reported").desc(),
        F.col("partition").desc(),
        F.col("offset").desc()
    )

    ultimas = datos.withColumn(
        "fila", F.row_number().over(ventana)
    ).filter(F.col("fila") == 1).drop("fila")

    print("Observaciones recibidas:", datos.count())
    print("Estaciones unicas:", ultimas.count())

    indicadores = ultimas.agg(
        F.count("*").alias("total_estaciones"),
        F.count(F.when(
            F.col("num_bikes_available") == 0, 1
        )).alias("estaciones_sin_bicicletas"),
        F.count(F.when(
            F.col("num_bikes_available") > 0, 1
        )).alias("estaciones_con_bicicletas")
    )

    indicadores = indicadores.withColumn(
        "porcentaje_estaciones_sin_bicicletas",
        F.when(
            F.col("total_estaciones") > 0,
            F.round(
                F.col("estaciones_sin_bicicletas") * 100.0 /
                F.col("total_estaciones"), 2
            )
        )
    ).withColumn(
        "fecha_calculo",
        F.date_format(
            F.current_timestamp(), "yyyy-MM-dd HH:mm:ss"
        )
    ).select(
        "fecha_calculo",
        "total_estaciones",
        "estaciones_sin_bicicletas",
        "estaciones_con_bicicletas",
        "porcentaje_estaciones_sin_bicicletas"
    ).cache()

    indicadores.show(truncate=False)

    indicadores.coalesce(1).write \
        .mode("overwrite").json(RESULTADO)

    print("JSON generado: " + RESULTADO)

spark.stop()
