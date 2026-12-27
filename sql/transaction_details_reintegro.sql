-- Plata que te devolvieron de un gasto (por ejemplo, en efectivo). Ejecutar antes de sql/gastos_totales.sql.
ALTER TABLE `hazel-pillar-400222.PRD.transaction_details`
  ADD COLUMN IF NOT EXISTS reintegro FLOAT64;
