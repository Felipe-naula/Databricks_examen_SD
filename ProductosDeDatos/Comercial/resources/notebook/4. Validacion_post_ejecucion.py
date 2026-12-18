# Databricks notebook source
# MAGIC %sql
# MAGIC SELECT 'bronce.clientes' AS tabla, COUNT(*) AS filas FROM comercial.bronce.clientes
# MAGIC UNION ALL
# MAGIC SELECT 'bronce.productos', COUNT(*) FROM comercial.bronce.productos
# MAGIC UNION ALL
# MAGIC SELECT 'bronce.ventas',    COUNT(*) FROM comercial.bronce.ventas
# MAGIC UNION ALL
# MAGIC SELECT 'plata.clientes',   COUNT(*) FROM comercial.plata.clientes
# MAGIC UNION ALL
# MAGIC SELECT 'plata.productos',  COUNT(*) FROM comercial.plata.productos
# MAGIC UNION ALL
# MAGIC SELECT 'plata.ventas',     COUNT(*) FROM comercial.plata.ventas;