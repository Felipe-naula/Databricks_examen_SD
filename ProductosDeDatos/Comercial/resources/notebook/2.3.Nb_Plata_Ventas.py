# Databricks notebook source
# MAGIC %md
# MAGIC # 2.3.Nb_Plata_Ventas
# MAGIC - **Qué hace:** Limpia `comercial.bronce.ventas`, cruza con versiones vigentes de clientes y productos en la `FechaVenta`, calcula `Monto` e inserta en `comercial.plata.ventas`.
# MAGIC - **Qué lee:** `comercial.bronce.ventas`, `comercial.plata.clientes` y `comercial.plata.productos`.
# MAGIC - **Qué escribe:** Tabla `comercial.plata.ventas` sin duplicar `VentaId`.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- limpiar ventas, validar vigencia en la fecha de venta y hacer MERGE por VentaId
# MAGIC CREATE OR REPLACE TEMP VIEW stg_ventas_limpias AS
# MAGIC SELECT
# MAGIC   TRIM(CAST(v.venta_id AS STRING)) AS VentaId,
# MAGIC   TRIM(CAST(v.cliente_id AS STRING)) AS ClienteId,
# MAGIC   TRIM(CAST(v.producto_id AS STRING)) AS ProductoId,
# MAGIC   CAST(TRIM(CAST(v.fecha_venta AS STRING)) AS TIMESTAMP) AS FechaVenta,
# MAGIC   TRY_CAST(TRIM(CAST(v.cantidad AS STRING)) AS INT) AS Cantidad,
# MAGIC   CAST(TRY_CAST(TRIM(CAST(v.cantidad AS STRING)) AS INT) AS DECIMAL(12,2)) * prod.Precio AS Monto
# MAGIC FROM comercial.bronce.ventas v
# MAGIC JOIN comercial.plata.clientes cli
# MAGIC   ON cli.ClienteId = TRIM(CAST(v.cliente_id AS STRING))
# MAGIC  AND cli.FechaInicio <= CAST(TRIM(CAST(v.fecha_venta AS STRING)) AS TIMESTAMP)
# MAGIC  AND (cli.FechaFin IS NULL OR CAST(TRIM(CAST(v.fecha_venta AS STRING)) AS TIMESTAMP) < cli.FechaFin)
# MAGIC JOIN comercial.plata.productos prod
# MAGIC   ON prod.ProductoId = TRIM(CAST(v.producto_id AS STRING))
# MAGIC  AND prod.FechaInicio <= CAST(TRIM(CAST(v.fecha_venta AS STRING)) AS TIMESTAMP)
# MAGIC  AND (prod.FechaFin IS NULL OR CAST(TRIM(CAST(v.fecha_venta AS STRING)) AS TIMESTAMP) < prod.FechaFin)
# MAGIC WHERE v.venta_id IS NOT NULL
# MAGIC   AND TRIM(CAST(v.venta_id AS STRING)) <> ''
# MAGIC   AND TRY_CAST(TRIM(CAST(v.cantidad AS STRING)) AS INT) > 0;
# MAGIC
# MAGIC MERGE INTO comercial.plata.ventas AS target
# MAGIC USING stg_ventas_limpias AS source
# MAGIC    ON target.VentaId = source.VentaId
# MAGIC WHEN NOT MATCHED THEN
# MAGIC   INSERT (
# MAGIC     VentaId,
# MAGIC     ClienteId,
# MAGIC     ProductoId,
# MAGIC     FechaVenta,
# MAGIC     Cantidad,
# MAGIC     Monto
# MAGIC   )
# MAGIC   VALUES (
# MAGIC     source.VentaId,
# MAGIC     source.ClienteId,
# MAGIC     source.ProductoId,
# MAGIC     source.FechaVenta,
# MAGIC     source.Cantidad,
# MAGIC     source.Monto
# MAGIC   );

# COMMAND ----------

# MAGIC %sql
# MAGIC -- comprobar ventas en plata
# MAGIC SELECT * FROM comercial.plata.ventas ORDER BY FechaVenta, VentaId;