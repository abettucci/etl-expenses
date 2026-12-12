-- Correcciones hechas a mano sobre un movimiento. Ejecutar antes de sql/gastos_totales.sql.
ALTER TABLE `hazel-pillar-400222.PRD.transaction_details`
  ADD COLUMN IF NOT EXISTS comercio STRING,
  ADD COLUMN IF NOT EXISTS categoria STRING,
  ADD COLUMN IF NOT EXISTS tipo_movimiento STRING;
