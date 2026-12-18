# Databricks notebook source
# COMMAND ----------
# 3.Nb_Oro_Telemetria - Agregacion de ultima lectura por dispositivo en capa Oro
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from delta.tables import DeltaTable

dbutils.widgets.text("catalogo", "telemetria", "Catalogo")
catalogo = dbutils.widgets.get("catalogo").strip() or "telemetria"

tabla_plata = f"{catalogo}.plata.lecturas"
tabla_oro_ultima = f"{catalogo}.oro.ultima_lectura_dispositivo"

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {tabla_oro_ultima} (
    DispositivoId STRING COMMENT 'Identificador del dispositivo',
    UltimaFechaLectura TIMESTAMP COMMENT 'Fecha y hora de la ultima lectura valida registrada',
    UltimaLecturaId STRING COMMENT 'Identificador de la ultima lectura valida',
    UltimaTemperaturaC DOUBLE COMMENT 'Ultima temperatura valida en grados Celsius',
    UltimaHumedadPct DOUBLE COMMENT 'Ultima humedad valida en porcentaje',
    EstadoTermico STRING COMMENT 'Estado termico correspondiente a la ultima lectura',
    FechaActualizacion TIMESTAMP COMMENT 'Fecha y hora de actualizacion del registro en Oro'
)
USING DELTA
""")

df_plata = spark.table(tabla_plata)

w_ult = Window.partitionBy("DispositivoId").orderBy(
    F.col("FechaLectura").desc(),
    F.col("LecturaId").desc()
)

df_ultima = (
    df_plata
    .withColumn("_rn", F.row_number().over(w_ult))
    .filter(F.col("_rn") == 1)
    .select(
        F.col("DispositivoId"),
        F.col("FechaLectura").alias("UltimaFechaLectura"),
        F.col("LecturaId").alias("UltimaLecturaId"),
        F.col("TemperaturaC").alias("UltimaTemperaturaC"),
        F.col("HumedadPct").alias("UltimaHumedadPct"),
        F.col("EstadoTermico"),
        F.current_timestamp().alias("FechaActualizacion")
    )
)

delta_oro = DeltaTable.forName(spark, tabla_oro_ultima)
(
    delta_oro.alias("tgt")
    .merge(
        df_ultima.alias("src"),
        "tgt.DispositivoId = src.DispositivoId"
    )
    .whenMatchedUpdate(set={
        "UltimaFechaLectura": "src.UltimaFechaLectura",
        "UltimaLecturaId": "src.UltimaLecturaId",
        "UltimaTemperaturaC": "src.UltimaTemperaturaC",
        "UltimaHumedadPct": "src.UltimaHumedadPct",
        "EstadoTermico": "src.EstadoTermico",
        "FechaActualizacion": "src.FechaActualizacion"
    })
    .whenNotMatchedInsertAll()
    .execute()
)