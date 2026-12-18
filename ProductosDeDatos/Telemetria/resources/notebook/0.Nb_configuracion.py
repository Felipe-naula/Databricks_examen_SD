# Databricks notebook source
# COMMAND ----------
# 0.Nb_configuracion - Configuracion centralizada del dominio Telemetria

dbutils.widgets.text("catalogo", "telemetria", "Catalogo")
dbutils.widgets.text("volumen_landing", "eventos", "VolumenLanding")
dbutils.widgets.text("volumen_checkpoints", "checkpoints", "VolumenCheckpoints")

catalogo = dbutils.widgets.get("catalogo").strip() or "telemetria"
vol_landing = dbutils.widgets.get("volumen_landing").strip() or "eventos"
vol_chk = dbutils.widgets.get("volumen_checkpoints").strip() or "checkpoints"

# Rutas de volumenes (Unity Catalog)
ruta_origen = f"/Volumes/{catalogo}/landing/{vol_landing}/"
ruta_chk_bronce = f"/Volumes/{catalogo}/bronce/{vol_chk}/bronce_lecturas"
ruta_chk_plata = f"/Volumes/{catalogo}/plata/{vol_chk}/plata_lecturas"

# Tablas por capa (Medallion)
tabla_bronce = f"{catalogo}.bronce.lecturas"
tabla_plata = f"{catalogo}.plata.lecturas"
tabla_oro_ultima = f"{catalogo}.oro.ultima_lectura_dispositivo"

print(f"Catalogo: {catalogo} | Origen: {ruta_origen}")
print(f"Bronce: {tabla_bronce} | Plata: {tabla_plata} | Oro: {tabla_oro_ultima}")