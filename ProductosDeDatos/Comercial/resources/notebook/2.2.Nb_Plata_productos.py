# Databricks notebook source
# MAGIC %md
# MAGIC # 2.2.Nb_Plata_productos
# MAGIC - **Qué hace:** Limpia, deduplica y aplica SCD Tipo 2 desde `comercial.bronce.productos` hacia `comercial.plata.productos`.
# MAGIC - **Qué lee:** Registros de `comercial.bronce.productos` posteriores a la marca de agua en `comercial.plata.productos`.
# MAGIC - **Qué escribe:** Tabla `comercial.plata.productos` con historial SCD2 y columna `Marca`.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- preparar lote con marca de agua
# MAGIC CREATE OR REPLACE TEMP VIEW stg_productos_dia AS
# MAGIC WITH marca_agua AS (
# MAGIC   SELECT COALESCE(MAX(FechaInicio), TIMESTAMP '1900-01-01 00:00:00') AS max_fecha
# MAGIC   FROM comercial.plata.productos
# MAGIC ),
# MAGIC base_limpia AS (
# MAGIC   SELECT
# MAGIC     TRIM(CAST(producto_id AS STRING)) AS ProductoId,
# MAGIC     INITCAP(TRIM(CAST(nombre AS STRING))) AS Nombre,
# MAGIC     INITCAP(TRIM(CAST(categoria AS STRING))) AS Categoria,
# MAGIC     TRY_CAST(TRIM(CAST(precio AS STRING)) AS DECIMAL(12,2)) AS Precio,
# MAGIC     CAST(NULL AS STRING) AS Marca,
# MAGIC     CAST(fecha_actualizacion AS TIMESTAMP) AS FechaActualizacion,
# MAGIC     _fecha_ingesta,
# MAGIC     ROW_NUMBER() OVER (
# MAGIC       PARTITION BY TRIM(CAST(producto_id AS STRING)), CAST(fecha_actualizacion AS DATE)
# MAGIC       ORDER BY CAST(fecha_actualizacion AS TIMESTAMP) DESC, _fecha_ingesta DESC
# MAGIC     ) AS rn
# MAGIC   FROM comercial.bronce.productos, marca_agua
# MAGIC   WHERE producto_id IS NOT NULL
# MAGIC     AND TRIM(CAST(producto_id AS STRING)) <> ''
# MAGIC     AND TRY_CAST(TRIM(CAST(precio AS STRING)) AS DECIMAL(12,2)) > 0
# MAGIC     AND CAST(fecha_actualizacion AS TIMESTAMP) > marca_agua.max_fecha
# MAGIC )
# MAGIC SELECT
# MAGIC   ProductoId,
# MAGIC   Nombre,
# MAGIC   Categoria,
# MAGIC   Precio,
# MAGIC   Marca,
# MAGIC   FechaActualizacion
# MAGIC FROM base_limpia
# MAGIC WHERE rn = 1
# MAGIC ORDER BY FechaActualizacion ASC, ProductoId ASC;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- 1) Deduplicar fuente diaria: 1 fila por ProductoId (la más reciente según FechaActualizacion)
# MAGIC CREATE OR REPLACE TEMP VIEW stg_productos_dedup AS
# MAGIC SELECT *
# MAGIC FROM (
# MAGIC   SELECT
# MAGIC     s.*,
# MAGIC     ROW_NUMBER() OVER (
# MAGIC       PARTITION BY s.ProductoId
# MAGIC       ORDER BY s.FechaActualizacion DESC NULLS LAST
# MAGIC     ) AS rn
# MAGIC   FROM stg_productos_dia s
# MAGIC   WHERE s.ProductoId IS NOT NULL
# MAGIC )
# MAGIC WHERE rn = 1;
# MAGIC
# MAGIC -- 2) Preparar filas de cierre (EsActual = FALSE) e inserción (EsActual = TRUE)
# MAGIC CREATE OR REPLACE TEMP VIEW merge_productos_scd2 AS
# MAGIC -- Rama A: Cerrar registro vigente si existe cambio de atributos y FechaActualizacion es posterior
# MAGIC SELECT
# MAGIC   CAST(s.ProductoId AS STRING) AS merge_key,
# MAGIC   s.ProductoId,
# MAGIC   t.Nombre,
# MAGIC   t.Categoria,
# MAGIC   t.Precio,
# MAGIC   t.Marca,
# MAGIC   t.FechaInicio,
# MAGIC   s.FechaActualizacion AS FechaFin,
# MAGIC   FALSE AS EsActual
# MAGIC FROM stg_productos_dedup s
# MAGIC JOIN comercial.plata.productos t
# MAGIC   ON t.ProductoId = s.ProductoId
# MAGIC  AND t.EsActual = TRUE
# MAGIC WHERE s.FechaActualizacion > t.FechaInicio
# MAGIC   AND (
# MAGIC     NOT (t.Nombre    <=> s.Nombre) OR
# MAGIC     NOT (t.Categoria <=> s.Categoria) OR
# MAGIC     NOT (t.Precio    <=> s.Precio) OR
# MAGIC     NOT (t.Marca     <=> s.Marca)
# MAGIC   )
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC -- Rama B: Insertar producto nuevo o nueva versión activa (merge_key = NULL fuerza WHEN NOT MATCHED)
# MAGIC SELECT
# MAGIC   CAST(NULL AS STRING) AS merge_key,
# MAGIC   s.ProductoId,
# MAGIC   s.Nombre,
# MAGIC   s.Categoria,
# MAGIC   s.Precio,
# MAGIC   s.Marca,
# MAGIC   s.FechaActualizacion AS FechaInicio,
# MAGIC   CAST(NULL AS TIMESTAMP) AS FechaFin,
# MAGIC   TRUE AS EsActual
# MAGIC FROM stg_productos_dedup s
# MAGIC LEFT JOIN comercial.plata.productos t
# MAGIC   ON t.ProductoId = s.ProductoId
# MAGIC  AND t.EsActual = TRUE
# MAGIC WHERE t.ProductoId IS NULL
# MAGIC    OR (
# MAGIC      s.FechaActualizacion > t.FechaInicio
# MAGIC      AND (
# MAGIC        NOT (t.Nombre    <=> s.Nombre) OR
# MAGIC        NOT (t.Categoria <=> s.Categoria) OR
# MAGIC        NOT (t.Precio    <=> s.Precio) OR
# MAGIC        NOT (t.Marca     <=> s.Marca)
# MAGIC      )
# MAGIC    );
# MAGIC
# MAGIC -- 3) Ejecutar MERGE SCD Tipo 2
# MAGIC MERGE INTO comercial.plata.productos AS target
# MAGIC USING merge_productos_scd2 AS source
# MAGIC    ON CAST(target.ProductoId AS STRING) = source.merge_key
# MAGIC   AND target.EsActual = TRUE
# MAGIC WHEN MATCHED THEN
# MAGIC   UPDATE SET
# MAGIC     target.FechaFin = source.FechaFin,
# MAGIC     target.EsActual = FALSE
# MAGIC WHEN NOT MATCHED THEN
# MAGIC   INSERT (
# MAGIC     ProductoId,
# MAGIC     Nombre,
# MAGIC     Categoria,
# MAGIC     Precio,
# MAGIC     Marca,
# MAGIC     FechaInicio,
# MAGIC     FechaFin,
# MAGIC     EsActual
# MAGIC   )
# MAGIC   VALUES (
# MAGIC     source.ProductoId,
# MAGIC     source.Nombre,
# MAGIC     source.Categoria,
# MAGIC     source.Precio,
# MAGIC     source.Marca,
# MAGIC     source.FechaInicio,
# MAGIC     source.FechaFin,
# MAGIC     source.EsActual
# MAGIC   );

# COMMAND ----------

# MAGIC %sql
# MAGIC -- comprobar productos
# MAGIC SELECT * FROM comercial.plata.productos ORDER BY ProductoId, FechaInicio;