# Databricks notebook source
# MAGIC
# MAGIC %sql
# MAGIC -- confirmación de columnas
# MAGIC
# MAGIC describe table comercial.bronce.clientes;
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC describe table comercial.bronce.productos;
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC describe table comercial.bronce.ventas;

# COMMAND ----------

# MAGIC %md
# MAGIC # 2.1.Nb_Plata_clientes_SCD2
# MAGIC - **Qué hace??:** Limpia, duplica y aplica SCD Tipo 2 desde `comercial.bronce.clientes` hacia `comercial.plata.clientes`.
# MAGIC - **Qué lee??:** Registros de `comercial.bronce.clientes` posteriores a la marca de agua en `comercial.plata.clientes`.
# MAGIC - **Qué escribe??:** Tabla `comercial.plata.clientes` con historial (`FechaInicio`, `FechaFin`, `EsActual`).

# COMMAND ----------

# MAGIC %sql
# MAGIC -- preparar lote nuevo de clientes con reglas de calidad y marca de agua
# MAGIC CREATE OR REPLACE TEMP VIEW stg_clientes_dia AS
# MAGIC WITH marca_agua AS (
# MAGIC   SELECT COALESCE(MAX(FechaInicio), TIMESTAMP '1900-01-01 00:00:00') AS max_fecha
# MAGIC   FROM comercial.plata.clientes
# MAGIC ),
# MAGIC base_limpia AS (
# MAGIC   SELECT
# MAGIC     TRIM(CAST(cliente_id AS STRING)) AS ClienteId,
# MAGIC     INITCAP(TRIM(CAST(nombre AS STRING))) AS Nombre,
# MAGIC     CASE
# MAGIC       WHEN TRIM(CAST(email AS STRING)) LIKE '%@%' THEN LOWER(TRIM(CAST(email AS STRING)))
# MAGIC       ELSE NULL
# MAGIC     END AS Email,
# MAGIC     INITCAP(TRIM(CAST(ciudad AS STRING))) AS Ciudad,
# MAGIC     INITCAP(TRIM(CAST(segmento AS STRING))) AS Segmento,
# MAGIC     CAST(fecha_actualizacion AS TIMESTAMP) AS FechaActualizacion,
# MAGIC     _fecha_ingesta,
# MAGIC     ROW_NUMBER() OVER (
# MAGIC       PARTITION BY TRIM(CAST(cliente_id AS STRING)), CAST(fecha_actualizacion AS DATE)
# MAGIC       ORDER BY CAST(fecha_actualizacion AS TIMESTAMP) DESC, _fecha_ingesta DESC
# MAGIC     ) AS rn
# MAGIC   FROM comercial.bronce.clientes, marca_agua
# MAGIC   WHERE cliente_id IS NOT NULL
# MAGIC     AND TRIM(CAST(cliente_id AS STRING)) <> ''
# MAGIC     AND CAST(fecha_actualizacion AS TIMESTAMP) > marca_agua.max_fecha
# MAGIC )
# MAGIC SELECT
# MAGIC   ClienteId,
# MAGIC   Nombre,
# MAGIC   Email,
# MAGIC   Ciudad,
# MAGIC   Segmento,
# MAGIC   FechaActualizacion
# MAGIC FROM base_limpia
# MAGIC WHERE rn = 1
# MAGIC ORDER BY FechaActualizacion ASC, ClienteId ASC;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- comprobar clientes cargados en plata
# MAGIC SELECT * FROM comercial.plata.clientes ORDER BY ClienteId, FechaInicio;