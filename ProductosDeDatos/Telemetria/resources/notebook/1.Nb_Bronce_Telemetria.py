# Databricks notebook source
# COMMAND ----------
# 1.Nb_Bronce_Telemetria - Ingesta incremental a capa Bronce
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType

dbutils.widgets.text("catalogo", "telemetria", "Catalogo")
dbutils.widgets.text("volumen_landing", "eventos", "VolumenLanding")
dbutils.widgets.text("volumen_checkpoints", "checkpoints", "VolumenCheckpoints")

catalogo = dbutils.widgets.get("catalogo").strip() or "telemetria"
vol_landing = dbutils.widgets.get("volumen_landing").strip() or "eventos"
vol_chk = dbutils.widgets.get("volumen_checkpoints").strip() or "checkpoints"

try:
    spark.sql(f"CREATE CATALOG IF NOT EXISTS {catalogo}")
except Exception as e:
    print(f"Aviso catalogo '{catalogo}': {e}")

for esquema in ["landing", "bronce", "plata", "oro"]:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalogo}.{esquema}")

spark.sql(f"CREATE VOLUME IF NOT EXISTS {catalogo}.landing.{vol_landing}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {catalogo}.bronce.{vol_chk}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {catalogo}.plata.{vol_chk}")

lecturas_schema = StructType([
    StructField("lectura_id", StringType(), nullable=True),
    StructField("dispositivo_id", StringType(), nullable=True),
    StructField("fecha_lectura", StringType(), nullable=True),
    StructField("temperatura", StringType(), nullable=True),
    StructField("humedad", StringType(), nullable=True),
])

ruta_origen = f"/Volumes/{catalogo}/landing/{vol_landing}/"
ruta_checkpoint = f"/Volumes/{catalogo}/bronce/{vol_chk}/bronce_lecturas"
tabla_destino = f"{catalogo}.bronce.lecturas"

query = (
    spark.readStream
    .format("csv")
    .option("header", "true")
    .schema(lecturas_schema)
    .load(ruta_origen)
    .withColumn("_archivo", F.col("_metadata.file_name"))
    .withColumn("_fecha_ingesta", F.current_timestamp())
    .writeStream
    .format("delta")
    .option("checkpointLocation", ruta_checkpoint)
    .trigger(availableNow=True)
    .toTable(tabla_destino)
)
query.awaitTermination()