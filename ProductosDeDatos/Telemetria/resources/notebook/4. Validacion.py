# Databricks notebook source
# MAGIC %sql
# MAGIC SELECT 'bronce.lecturas' AS tabla_o_metrica, COUNT(*) AS total
# MAGIC FROM telemetria.bronce.lecturas
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT 'plata.lecturas' AS tabla_o_metrica, COUNT(*) AS total
# MAGIC FROM telemetria.plata.lecturas
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT 'plata.lecturas (EstadoTermico = Alerta)' AS tabla_o_metrica, COUNT(*) AS total
# MAGIC FROM telemetria.plata.lecturas
# MAGIC WHERE EstadoTermico = 'Alerta'
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT 'oro.ultima_lectura_dispositivo' AS tabla_o_metrica, COUNT(*) AS total
# MAGIC FROM telemetria.oro.ultima_lectura_dispositivo;