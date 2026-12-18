# Databricks notebook source
# MAGIC %md
# MAGIC # 0.Nb_Configuracion — Comercial
# MAGIC - **Qué hace:** Crea el catálogo, esquemas, volumen, carpetas de entrada y tablas de plata para Comercial.
# MAGIC - **Qué lee:** Widget `catalogo`.
# MAGIC - **Qué escribe:** Objetos en Unity Catalog (`landing`, `bronce`, `plata`, `oro`), carpetas en el volumen y tablas en `plata`.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS comercial.plata.clientes (
# MAGIC   ClienteId STRING COMMENT 'Id único del cliente',
# MAGIC   Nombre STRING COMMENT 'Nombre del cliente',
# MAGIC   Email STRING COMMENT 'Correo electrónico',
# MAGIC   Ciudad STRING COMMENT 'Ciudad del cliente',
# MAGIC   Segmento STRING COMMENT 'Segmento del cliente',
# MAGIC   FechaActualizacion TIMESTAMP COMMENT 'Fecha de actualización',
# MAGIC   FechaInicio TIMESTAMP COMMENT 'Inicio de vigencia SCD2',
# MAGIC   FechaFin TIMESTAMP COMMENT 'Fin de vigencia SCD2',
# MAGIC   EsActual BOOLEAN COMMENT 'Versión vigente actual'
# MAGIC )
# MAGIC USING DELTA
# MAGIC CLUSTER BY AUTO
# MAGIC COMMENT 'Clientes en capa plata'
# MAGIC TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true');
# MAGIC
# MAGIC CREATE TABLE IF NOT EXISTS comercial.plata.productos (
# MAGIC   ProductoId STRING COMMENT 'Id único del producto',
# MAGIC   Nombre STRING COMMENT 'Nombre del producto',
# MAGIC   Categoria STRING COMMENT 'Categoría del producto',
# MAGIC   Precio DECIMAL(12,2) COMMENT 'Precio unitario',
# MAGIC   Marca STRING COMMENT 'Marca del producto',
# MAGIC   FechaActualizacion TIMESTAMP COMMENT 'Fecha de actualización',
# MAGIC   FechaInicio TIMESTAMP COMMENT 'Inicio de vigencia SCD2',
# MAGIC   FechaFin TIMESTAMP COMMENT 'Fin de vigencia SCD2',
# MAGIC   EsActual BOOLEAN COMMENT 'Versión vigente actual'
# MAGIC )
# MAGIC USING DELTA
# MAGIC CLUSTER BY AUTO
# MAGIC COMMENT 'Productos en capa plata'
# MAGIC TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true');
# MAGIC
# MAGIC CREATE TABLE IF NOT EXISTS comercial.plata.ventas (
# MAGIC   VentaId STRING COMMENT 'Id único de la venta',
# MAGIC   FechaVenta TIMESTAMP COMMENT 'Fecha y hora de la venta',
# MAGIC   ClienteId STRING COMMENT 'Id del cliente',
# MAGIC   ProductoId STRING COMMENT 'Id del producto',
# MAGIC   Cantidad INT COMMENT 'Unidades vendidas',
# MAGIC   PrecioUnitario DECIMAL(12,2) COMMENT 'Precio unitario',
# MAGIC   Monto DECIMAL(12,2) COMMENT 'Monto total de la venta',
# MAGIC   CiudadVenta STRING COMMENT 'Ciudad de la venta'
# MAGIC )
# MAGIC USING DELTA
# MAGIC CLUSTER BY AUTO
# MAGIC COMMENT 'Ventas en capa plata';