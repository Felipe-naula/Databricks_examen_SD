# Databricks notebook source
# MAGIC %md
# MAGIC # 1.Nb_Bronce_Comercial
# MAGIC - **Qué hace???:** Carga los archivos crudos del volumen `landing/archivos` (lote diario) hacia las tablas Delta de `comercial.bronce`.
# MAGIC - **Qué lee????:** Archivos en `/Volumes/comercial/landing/archivos/{clientes,productos,ventas}`.
# MAGIC - **Qué escribe????:** Tablas `comercial.bronce.{clientes,productos,ventas}` con linaje (`_archivo`, `_fecha_ingesta`).

# COMMAND ----------

# MAGIC %sql
# MAGIC -- cargar clientes
# MAGIC USE CATALOG comercial;
# MAGIC USE SCHEMA bronce;
# MAGIC
# MAGIC CREATE TABLE IF NOT EXISTS clientes
# MAGIC USING DELTA
# MAGIC COMMENT 'Datos crudos de clientes desde landing/archivos/clientes/'
# MAGIC TBLPROPERTIES ('capa' = 'bronce', 'delta.enableChangeDataFeed' = 'true');
# MAGIC
# MAGIC COPY INTO clientes
# MAGIC FROM (
# MAGIC   SELECT *,
# MAGIC          _metadata.file_name AS _archivo,
# MAGIC          current_timestamp() AS _fecha_ingesta
# MAGIC   FROM '/Volumes/comercial/landing/archivos/clientes/'
# MAGIC )
# MAGIC FILEFORMAT = CSV
# MAGIC FORMAT_OPTIONS ('header' = 'true', 'mergeSchema' = 'true')
# MAGIC COPY_OPTIONS ('mergeSchema' = 'true');

# COMMAND ----------

# MAGIC %sql
# MAGIC -- cargar ventas
# MAGIC CREATE TABLE IF NOT EXISTS comercial.bronce.ventas
# MAGIC USING DELTA
# MAGIC COMMENT 'Datos crudos de ventas desde landing/archivos/ventas/'
# MAGIC TBLPROPERTIES ('capa' = 'bronce', 'delta.enableChangeDataFeed' = 'true');
# MAGIC
# MAGIC COPY INTO comercial.bronce.ventas
# MAGIC FROM (
# MAGIC   SELECT *,
# MAGIC          _metadata.file_name AS _archivo,
# MAGIC          current_timestamp() AS _fecha_ingesta
# MAGIC   FROM '/Volumes/comercial/landing/archivos/ventas/'
# MAGIC )
# MAGIC FILEFORMAT = CSV
# MAGIC FORMAT_OPTIONS ('header' = 'true', 'mergeSchema' = 'true')
# MAGIC COPY_OPTIONS ('mergeSchema' = 'true');

# COMMAND ----------

# MAGIC %sql
# MAGIC -- cargar productos
# MAGIC CREATE TABLE IF NOT EXISTS comercial.bronce.productos
# MAGIC USING DELTA
# MAGIC COMMENT 'Datos crudos de productos desde landing/archivos/productos/'
# MAGIC TBLPROPERTIES ('capa' = 'bronce', 'delta.enableChangeDataFeed' = 'true');
# MAGIC
# MAGIC COPY INTO comercial.bronce.productos
# MAGIC FROM (
# MAGIC   SELECT *,
# MAGIC          _metadata.file_name AS _archivo,
# MAGIC          current_timestamp() AS _fecha_ingesta
# MAGIC   FROM '/Volumes/comercial/landing/archivos/productos/'
# MAGIC )
# MAGIC FILEFORMAT = CSV
# MAGIC FORMAT_OPTIONS ('header' = 'true', 'mergeSchema' = 'true')
# MAGIC COPY_OPTIONS ('mergeSchema' = 'true');