# Databricks notebook source
# MAGIC %md
# MAGIC # 3.Nb_Oro_Comercial
# MAGIC - **Qué hace:** Recalcula por completo las tablas analíticas de negocio  `comercial.oro` desde `comercial.plata`.
# MAGIC - **Qué lee:** `comercial.plata.ventas`, `comercial.plata.clientes` y `comercial.plata.productos`.
# MAGIC - **Qué escribe:** `ventas_diarias`, `ventas_por_ciudad`, `ranking_productos` y `clientes_top` en `comercial.oro`.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- recalcular ventas diarias y monto acumulado
# MAGIC CREATE OR REPLACE TABLE comercial.oro.ventas_diarias
# MAGIC USING DELTA
# MAGIC COMMENT 'Métricas diarias de ventas y monto acumulado desde Plata'
# MAGIC AS
# MAGIC WITH base_diaria AS (
# MAGIC   SELECT
# MAGIC     CAST(FechaVenta AS DATE) AS Fecha,
# MAGIC     COUNT(DISTINCT VentaId) AS NumeroVentas,
# MAGIC     SUM(Cantidad) AS Unidades,
# MAGIC     CAST(SUM(Monto) AS DECIMAL(14,2)) AS MontoTotal,
# MAGIC     CAST(SUM(Monto) / NULLIF(COUNT(DISTINCT VentaId), 0) AS DECIMAL(14,2)) AS TicketPromedio
# MAGIC   FROM comercial.plata.ventas
# MAGIC   GROUP BY CAST(FechaVenta AS DATE)
# MAGIC )
# MAGIC SELECT
# MAGIC   Fecha,
# MAGIC   NumeroVentas,
# MAGIC   Unidades,
# MAGIC   MontoTotal,
# MAGIC   TicketPromedio,
# MAGIC   CAST(SUM(MontoTotal) OVER (ORDER BY Fecha ASC ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS DECIMAL(14,2)) AS MontoAcumulado
# MAGIC FROM base_diaria
# MAGIC ORDER BY Fecha ASC;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- recalcular ventas por ciudad del cliente vigente en la fecha de venta y % participación
# MAGIC CREATE OR REPLACE TABLE comercial.oro.ventas_por_ciudad
# MAGIC USING DELTA
# MAGIC COMMENT 'Monto por ciudad vigente del cliente en la fecha de venta y participación porcentual'
# MAGIC AS
# MAGIC WITH ventas_ciudad AS (
# MAGIC   SELECT
# MAGIC     COALESCE(cli.Ciudad, 'Sin Ciudad') AS Ciudad,
# MAGIC     CAST(SUM(v.Monto) AS DECIMAL(14,2)) AS MontoTotal
# MAGIC   FROM comercial.plata.ventas v
# MAGIC   LEFT JOIN comercial.plata.clientes cli
# MAGIC     ON cli.ClienteId = v.ClienteId
# MAGIC    AND cli.FechaInicio <= v.FechaVenta
# MAGIC    AND (cli.FechaFin IS NULL OR v.FechaVenta < cli.FechaFin)
# MAGIC   GROUP BY COALESCE(cli.Ciudad, 'Sin Ciudad')
# MAGIC )
# MAGIC SELECT
# MAGIC   Ciudad,
# MAGIC   MontoTotal,
# MAGIC   CAST(
# MAGIC     100.0 * MontoTotal / NULLIF(SUM(MontoTotal) OVER (), 0)
# MAGIC     AS DECIMAL(6,2)
# MAGIC   ) AS ParticipacionPct
# MAGIC FROM ventas_ciudad
# MAGIC ORDER BY MontoTotal DESC, Ciudad ASC;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- recalcular ranking de productos por monto
# MAGIC CREATE OR REPLACE TABLE comercial.oro.ranking_productos
# MAGIC USING DELTA
# MAGIC COMMENT 'Unidades, monto y puesto (DENSE_RANK) por producto'
# MAGIC AS
# MAGIC WITH ventas_producto AS (
# MAGIC   SELECT
# MAGIC     v.ProductoId,
# MAGIC     COALESCE(prod.Nombre, v.ProductoId) AS NombreProducto,
# MAGIC     SUM(v.Cantidad) AS Unidades,
# MAGIC     CAST(SUM(v.Monto) AS DECIMAL(14,2)) AS Monto
# MAGIC   FROM comercial.plata.ventas v
# MAGIC   LEFT JOIN comercial.plata.productos prod
# MAGIC     ON prod.ProductoId = v.ProductoId
# MAGIC    AND prod.FechaInicio <= v.FechaVenta
# MAGIC    AND (prod.FechaFin IS NULL OR v.FechaVenta < prod.FechaFin)
# MAGIC   GROUP BY v.ProductoId, COALESCE(prod.Nombre, v.ProductoId)
# MAGIC )
# MAGIC SELECT
# MAGIC   ProductoId,
# MAGIC   NombreProducto,
# MAGIC   Unidades,
# MAGIC   Monto,
# MAGIC   DENSE_RANK() OVER (ORDER BY Monto DESC) AS Puesto
# MAGIC FROM ventas_producto
# MAGIC ORDER BY Puesto ASC, Monto DESC, ProductoId ASC;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- recalcular ranking de clientes vigentes dentro de su ciudad actual con ROW_NUMBER
# MAGIC CREATE OR REPLACE TABLE comercial.oro.clientes_top
# MAGIC USING DELTA
# MAGIC COMMENT 'Compras, monto y posición por cliente vigente dentro de su ciudad'
# MAGIC AS
# MAGIC WITH cliente_vigente AS (
# MAGIC   SELECT
# MAGIC     ClienteId,
# MAGIC     Nombre,
# MAGIC     Ciudad
# MAGIC   FROM comercial.plata.clientes
# MAGIC   WHERE EsActual = TRUE
# MAGIC ),
# MAGIC compras_cliente AS (
# MAGIC   SELECT
# MAGIC     cv.ClienteId,
# MAGIC     cv.Nombre,
# MAGIC     COALESCE(cv.Ciudad, 'Sin Ciudad') AS Ciudad,
# MAGIC     COUNT(DISTINCT v.VentaId) AS Compras,
# MAGIC     CAST(COALESCE(SUM(v.Monto), 0) AS DECIMAL(14,2)) AS Monto
# MAGIC   FROM cliente_vigente cv
# MAGIC   LEFT JOIN comercial.plata.ventas v
# MAGIC     ON v.ClienteId = cv.ClienteId
# MAGIC   GROUP BY cv.ClienteId, cv.Nombre, COALESCE(cv.Ciudad, 'Sin Ciudad')
# MAGIC )
# MAGIC SELECT
# MAGIC   ClienteId,
# MAGIC   Nombre,
# MAGIC   Ciudad,
# MAGIC   Compras,
# MAGIC   Monto,
# MAGIC   ROW_NUMBER() OVER (PARTITION BY Ciudad ORDER BY Monto DESC, Compras DESC, ClienteId ASC) AS PuestoCiudad
# MAGIC FROM compras_cliente
# MAGIC ORDER BY Ciudad ASC, PuestoCiudad ASC;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- comprobar tablas generadas en oro
# MAGIC SELECT 'ventas_diarias' AS tabla, COUNT(*) AS filas FROM comercial.oro.ventas_diarias
# MAGIC UNION ALL
# MAGIC SELECT 'ventas_por_ciudad', COUNT(*) FROM comercial.oro.ventas_por_ciudad
# MAGIC UNION ALL
# MAGIC SELECT 'ranking_productos', COUNT(*) FROM comercial.oro.ranking_productos
# MAGIC UNION ALL
# MAGIC SELECT 'clientes_top', COUNT(*) FROM comercial.oro.clientes_top;