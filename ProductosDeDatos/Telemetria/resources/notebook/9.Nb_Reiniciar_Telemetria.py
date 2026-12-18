# Databricks notebook source
# COMMAND ----------
# 9.Nb_Reiniciar_Telemetria - Reinicio controlado de tablas y checkpoints de Telemetria
dbutils.widgets.text("catalogo", "telemetria", "Catalogo")
dbutils.widgets.text("volumen_checkpoints", "checkpoints", "VolumenCheckpoints")

catalogo = dbutils.widgets.get("catalogo").strip() or "telemetria"
vol_chk = dbutils.widgets.get("volumen_checkpoints").strip() or "checkpoints"

for tabla in [
    f"{catalogo}.bronce.lecturas",
    f"{catalogo}.plata.lecturas",
    f"{catalogo}.oro.ultima_lectura_dispositivo",
]:
    spark.sql(f"DROP TABLE IF EXISTS {tabla}")

for ruta_chk in [
    f"/Volumes/{catalogo}/bronce/{vol_chk}/bronce_lecturas",
    f"/Volumes/{catalogo}/plata/{vol_chk}/plata_lecturas",
]:
    dbutils.fs.rm(ruta_chk, recurse=True)

print("Reinicio de Telemetria completado.")