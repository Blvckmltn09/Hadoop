import os
import sys
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StringType, LongType

BASE = "file:///tmp/bicing_abastecimiento_Blvckmltn09"
EVENTOS = BASE + "/eventos"
ESQUEMA = (StructType().add("station_id", StringType())
           .add("num_bikes_available", LongType()).add("num_docks_available", LongType())
           .add("last_reported", LongType()))


def capturar(spark):
    entrada = (spark.readStream.format("kafka")
               .option("kafka.bootstrap.servers", os.getenv("KAFKA_BOOTSTRAP_SPARK", "kafka:9092"))
               .option("subscribe", "bicing_abastecimiento_Blvckmltn09").option("startingOffsets", "earliest").load())
    registros = entrada.select(
        F.from_json(F.col("value").cast("string"), ESQUEMA).alias("e"), "offset"
    ).select("e.*", "offset").dropna()
    consulta = (registros.writeStream.format("json").outputMode("append")
                .option("path", EVENTOS).option("checkpointLocation", BASE + "/checkpoint").start())
    finalizar = os.getenv("CITYBIKES_FIN")
    if finalizar:
        while not consulta.awaitTermination(2):
            if os.path.isfile(finalizar):
                consulta.stop()
                break
    else:
        consulta.awaitTermination()


def calcular(spark):
    esquema_eventos = ESQUEMA.add("offset", LongType())
    registros = spark.read.schema(esquema_eventos).json(EVENTOS)

    orden = Window.partitionBy("station_id").orderBy(
        F.desc("last_reported"), F.desc("offset")
    )
    actuales = (registros.withColumn("fila", F.row_number().over(orden))
                .filter(F.col("fila") == 1))

    totales = actuales.agg(
        F.count("*").alias("total_estaciones"),
        F.count(F.when(F.col("num_bikes_available") == 0, 1))
         .alias("estaciones_sin_bicicletas"),
        F.count(F.when(F.col("num_bikes_available") > 0, 1))
         .alias("estaciones_con_bicicletas")
    )

    porcentaje = F.when(
        F.col("total_estaciones") > 0,
        F.round(100.0 * F.col("estaciones_sin_bicicletas")
                / F.col("total_estaciones"), 2)
    )

    indicadores = (totales
        .withColumn("porcentaje_estaciones_sin_bicicletas", porcentaje)
        .withColumn("fecha_calculo",
                    F.date_format(F.current_timestamp(), "yyyy-MM-dd HH:mm:ss"))
        .cache())

    indicadores.show(truncate=False, vertical=True)
    fila = indicadores.first().asDict()

    # Conservar los cinco campos del JSON, incluso si el porcentaje es nulo.
    import json
    spark.sparkContext.parallelize([json.dumps(fila)], 1) \
        .saveAsTextFile(BASE + "/json_" + fila["fecha_calculo"].replace(":", "-").replace(" ", "_"))
    (indicadores.coalesce(1).write.mode("overwrite")
     .option("header", "true").csv(BASE + "/indicadores_csv"))


if __name__ == "__main__":
    spark = SparkSession.builder.master("local[1]").appName("Citybikes_Milton").getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    spark.sparkContext.setLogLevel("ERROR")
    try:
        if sys.argv[1] == "captura":
            capturar(spark)
        elif sys.argv[1] == "indicadores":
            calcular(spark)
        else:
            raise ValueError("Use captura o indicadores")
    finally:
        spark.stop()
