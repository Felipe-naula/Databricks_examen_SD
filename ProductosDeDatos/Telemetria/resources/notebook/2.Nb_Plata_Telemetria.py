# Databricks notebook source
# COMMAND ----------
# 2.Nb_Plata_Telemetria - Limpieza, tipado, reglas de calidad y MERGE idempotente en Plata
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from delta.tables import DeltaTable

dbutils.widgets.text("catalogo", "telemetria", "Catalogo")
dbutils.widgets.text("volumen_checkpoints", "checkpoints", "VolumenCheckpoints")

catalogo = dbutils.widgets.get("catalogo").strip() or "telemetria"
vol_chk = dbutils.widgets.get("volumen_checkpoints").strip() or "checkpoints"

tabla_bronce = f"{catalogo}.bronce.lecturas"
tabla_plata = f"{catalogo}.plata.lecturas"
ruta_checkpoint_plata = f"/Volumes/{catalogo}/plata/{vol_chk}/plata_lecturas"

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {tabla_plata} (
    LecturaId STRING COMMENT 'Identificador unico de la lectura del sensor',
    DispositivoId STRING COMMENT 'Identificador normalizado del dispositivo en mayusculas y sin espacios',
    FechaLectura TIMESTAMP COMMENT 'Marca de tiempo de la lectura',
    TemperaturaC DOUBLE COMMENT 'Temperatura en grados Celsius',
    HumedadPct DOUBLE COMMENT 'Humedad relativa en porcentaje',
    EstadoTermico STRING COMMENT 'Estado termico: Alerta si TemperaturaC > 30, Normal en caso contrario',
    ArchivoOrigen STRING COMMENT 'Nombre del archivo CSV de origen',
    FechaIngesta TIMESTAMP COMMENT 'Fecha y hora de ingesta en Bronce',
    FechaProcesamiento TIMESTAMP COMMENT 'Fecha y hora de procesamiento en Plata'
)
USING DELTA
""")

def procesar_batch_plata(df_batch, batch_id):
    if df_batch.isEmpty():
        return

    df_limpio = (
        df_batch
        .withColumn("LecturaId", F.trim(F.col("lectura_id")))
        .withColumn("DispositivoId", F.upper(F.trim(F.col("dispositivo_id"))))
        .withColumn("FechaLectura", F.to_timestamp(F.trim(F.col("fecha_lectura"))))
        .withColumn("TemperaturaC", F.expr("try_cast(trim(temperatura) as double)"))
        .withColumn("HumedadPct", F.expr("try_cast(trim(humedad) as double)"))
        .filter(
            F.col("LecturaId").isNotNull() & (F.col("LecturaId") != "") &
            F.col("DispositivoId").isNotNull() & (F.col("DispositivoId") != "") &
            F.col("FechaLectura").isNotNull() &
            F.col("TemperaturaC").isNotNull() &
            F.col("HumedadPct").isNotNull() &
            (F.col("TemperaturaC") >= -20.0) &
            (F.col("TemperaturaC") <= 100.0)
        )
        .withColumn(
            "EstadoTermico",
            F.when(F.col("TemperaturaC") > 30.0, F.lit("Alerta")).otherwise(F.lit("Normal"))
        )
        .withColumn("ArchivoOrigen", F.col("_archivo"))
        .withColumn("FechaIngesta", F.col("_fecha_ingesta"))
        .withColumn("FechaProcesamiento", F.current_timestamp())
    )

    # Deduplicar dentro del batch quedandonos con la lectura mas reciente por LecturaId
    w = Window.partitionBy("LecturaId").orderBy(F.col("FechaLectura").desc(), F.col("FechaIngesta").desc())
    df_dedup = (
        df_limpio
        .withColumn("_rn", F.row_number().over(w))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
        .select(
            "LecturaId",
            "DispositivoId",
            "FechaLectura",
            "TemperaturaC",
            "HumedadPct",
            "EstadoTermico",
            "ArchivoOrigen",
            "FechaIngesta",
            "FechaProcesamiento"
        )
    )

    if df_dedup.isEmpty():
        return

    delta_plata = DeltaTable.forName(spark, tabla_plata)
    (
        delta_plata.alias("tgt")
        .merge(
            df_dedup.alias("src"),
            "tgt.LecturaId = src.LecturaId"
        )
        .whenMatchedUpdate(set={
            "DispositivoId": "src.DispositivoId",
            "FechaLectura": "src.FechaLectura",
            "TemperaturaC": "src.TemperaturaC",
            "HumedadPct": "src.HumedadPct",
            "EstadoTermico": "src.EstadoTermico",
            "ArchivoOrigen": "src.ArchivoOrigen",
            "FechaIngesta": "src.FechaIngesta",
            "FechaProcesamiento": "src.FechaProcesamiento"
        })
        .whenNotMatchedInsertAll()
        .execute()
    )

query_plata = (
    spark.readStream
    .format("delta")
    .table(tabla_bronce)
    .writeStream
    .foreachBatch(procesar_batch_plata)
    .option("checkpointLocation", ruta_checkpoint_plata)
    .trigger(availableNow=True)
    .start()
)
query_plata.awaitTermination()