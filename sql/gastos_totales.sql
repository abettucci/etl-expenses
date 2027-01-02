-- Vista de movimientos. monto_total es positivo solo en gastos; tipo_movimiento dice qué es cada fila.
CREATE OR REPLACE VIEW `hazel-pillar-400222.PRD.gastos_totales` AS
WITH base AS (
  -- SANTANDER TRANSFER
  SELECT
    SAFE_CAST(NULLIF(TRIM(CAST(DATE AS STRING)), '') AS TIMESTAMP) as fecha,
    'transferencia' as metodo_pago,
    CAST(NULL AS STRING) as tarjeta,
    CAST(NULL AS STRING) as nro_tarjeta,
    CAST(NULL AS STRING) as cuotas,
    divisa,
    destinatario AS comercio,
    CAST(NULL AS STRING) AS producto,
    CAST(NULL AS STRING) AS categoria,
    CAST(NULL AS FLOAT64) AS cantidad_o_peso,
    CAST(NULL AS FLOAT64) AS precio_unit,
    SAFE_CAST(importe AS FLOAT64) monto_total,
    'bank_transfers' as extraido_de,
    CAST(NRO_COMPROBANTE AS STRING) AS transaction_key,
    CAST(extraido_en AS TIMESTAMP) extraido_en,
    'gasto' AS tipo_movimiento
  FROM hazel-pillar-400222.PRD.bank_transfers

  UNION ALL

  -- SANTANDER tarjeta
  SELECT
    TIMESTAMP(SAFE.PARSE_DATE('%d/%m/%Y', NULLIF(TRIM(FECHA_PAGO), ''))) as fecha,
    'Tarjeta de credito' as metodo_pago,
    CAST(TARJETA AS STRING) as tarjeta,
    CAST(nro_tarjeta AS STRING) as nro_tarjeta,
    CAST(cuotas AS STRING) as cuotas,
    divisa,
    comercio,
    CAST(NULL AS STRING) AS producto,
    CAST(NULL AS STRING) AS categoria,
    CAST(NULL AS FLOAT64) AS cantidad_o_peso,
    CAST(NULL AS FLOAT64) AS precio_unit,
    SAFE_CAST(MONTO AS FLOAT64) monto_total,
    'bank_payments' as extraido_de,
    CAST(MESSAGE_ID AS STRING) AS transaction_key,
    CAST(extraido_en AS TIMESTAMP) extraido_en,
    'gasto' AS tipo_movimiento
  FROM hazel-pillar-400222.PRD.bank_payments

  UNION ALL

  -- MP
  SELECT DISTINCT
    SAFE_CAST(NULLIF(TRIM(CAST(TRANSACTION_DATE AS STRING)), '') AS TIMESTAMP) as fecha,
    CASE WHEN TRIM(payment_method_type) = '' THEN NULL ELSE payment_method_type END as metodo_pago,
    CASE WHEN TRIM(payment_method) = '' THEN NULL ELSE payment_method END as tarjeta,
    CAST(card_initial_number AS STRING) AS nro_tarjeta,
    CAST(installments AS STRING) as cuotas,
    settlement_currency as divisa,
    -- El nombre del destinatario viene en STORE_NAME, POS_NAME o SALE_DETAIL según la operación.
    MAX(COALESCE(
      NULLIF(NULLIF(TRIM(store_name), ''), 'nan'),
      IF(REGEXP_CONTAINS(IFNULL(pos_name, ''), r'^\s*([0-9.]*|nan)\s*$'), NULL, TRIM(pos_name)),
      IF(REGEXP_CONTAINS(IFNULL(sale_detail, ''), r'(?i)item adicional|^\s*"?(varios|nan)?"?\s*$'), NULL, TRIM(REPLACE(sale_detail, '"', '')))
    )) as comercio,
    CAST(NULL AS STRING) AS producto,
    CAST(NULL AS STRING) AS categoria,
    CAST(NULL AS FLOAT64) AS cantidad_o_peso,
    CAST(NULL AS FLOAT64) AS precio_unit,
    ABS(SAFE_CAST(SETTLEMENT_NET_AMOUNT AS FLOAT64)) monto_total,
    'mp_data' as extraido_de,
    CAST(SOURCE_ID AS STRING) AS transaction_key,
    MAX(SAFE_CAST(NULLIF(TRIM(CAST(report_date AS STRING)), '') AS TIMESTAMP)) as extraido_en,
    CASE
      WHEN TRANSACTION_TYPE = 'PAYOUTS' THEN 'retiro'
      WHEN UPPER(TRANSACTION_TYPE) IN ('REFUND', 'CASHBACK') OR TRANSACTION_TYPE = 'Devolución de dinero' THEN 'ingreso'
      -- REAL_AMOUNT says whether money left (<0) or entered (>0) the account.
      WHEN SAFE_CAST(REAL_AMOUNT AS FLOAT64) < 0 THEN 'gasto'
      WHEN SAFE_CAST(REAL_AMOUNT AS FLOAT64) > 0 THEN 'ingreso'
      -- A credit card purchase does not move the account balance.
      WHEN PAYMENT_METHOD_TYPE IN ('Tarjeta de crédito', 'credit_card') THEN 'gasto'
      WHEN SAFE_CAST(SETTLEMENT_NET_AMOUNT AS FLOAT64) < 0 THEN 'gasto'
      ELSE 'ingreso'
    END AS tipo_movimiento
  FROM hazel-pillar-400222.PRD.mp_data
  GROUP BY ALL

  UNION ALL

  -- MP TRANSFER
  SELECT
    TIMESTAMP(DATE) as fecha,
    'transferencia' as metodo_pago,
    CAST(NULL AS STRING) as tarjeta,
    CAST(NULL AS STRING) AS nro_tarjeta,
    CAST(NULL AS STRING) as cuotas,
    'ARS' as divisa,
    receptor as comercio,
    CAST(NULL AS STRING) AS producto,
    CAST(NULL AS STRING) AS categoria,
    CAST(NULL AS FLOAT64) AS cantidad_o_peso,
    CAST(NULL AS FLOAT64) AS precio_unit,
    SAFE_CAST(MONTO AS FLOAT64) monto_total,
    'mp_transfer_data' as extraido_de,
    CAST(message_id AS STRING) AS transaction_key,
    SAFE_CAST(NULLIF(TRIM(CAST(extraido_en AS STRING)), '') AS TIMESTAMP) extraido_en,
    'gasto' AS tipo_movimiento
  FROM hazel-pillar-400222.PRD.mp_transfer_data

  UNION ALL

  -- CARREFOUR
  SELECT
    -- Carrefour prints two-digit years (26/11/26); %Y would read them as year 0026.
    TIMESTAMP(IF(REGEXP_CONTAINS(TRIM(FECHA), r'/[0-9]{2}$'),
                 SAFE.PARSE_DATE('%d/%m/%y', TRIM(FECHA)),
                 SAFE.PARSE_DATE('%d/%m/%Y', NULLIF(TRIM(FECHA), '')))) as fecha,
    'dinero en cuenta' AS metodo_pago,
    CAST(NULL AS STRING) as tarjeta,
    CAST(NULL AS STRING) as nro_tarjeta,
    CAST(NULL AS STRING) as cuotas,
    'ARS' as divisa,
    'Carrefour' AS comercio,
    CAST(producto AS STRING) AS producto,
    CAST(categoria AS STRING) AS categoria,
    CAST(CASE WHEN cantidad = 0 THEN peso ELSE cantidad END AS FLOAT64) AS cantidad_o_peso,
    CAST(precio_unit AS FLOAT64) AS precio_unit,
    CAST(monto_total AS FLOAT64) AS monto_total,
    'carrefour_data' as extraido_de,
    CONCAT(CAST(nro_ticket AS STRING), '|', CAST(producto AS STRING)) AS transaction_key,
    CAST(PARSE_DATE('%d/%m/%y', FECHA) AS TIMESTAMP) as extraido_en,
    'gasto' AS tipo_movimiento
  FROM hazel-pillar-400222.PRD.carrefour_data
  GROUP BY ALL

  UNION ALL
  
  -- SUPERMARKET RECEIPTS
  SELECT
    SAFE_CAST(
    NULLIF(TRIM(CAST(TRANSACTION_DATE AS STRING)), '')
    AS TIMESTAMP
  ) as fecha,
    CAST(payment_method AS STRING) AS metodo_pago,
    CAST(NULL AS STRING) as tarjeta,
    CAST(NULL AS STRING) as nro_tarjeta,
    CAST(NULL AS STRING) as cuotas,
    currency as divisa,
    merchant_name AS comercio,
    CAST(ITEM_NAME AS STRING) producto,
    CAST('' AS STRING) AS categoria,
    CAST(CASE WHEN ITEM_QUANTITY = 0 THEN ROUND(SAFE_DIVIDE(ITEM_TOTAL_PRICE, ITEM_UNIT_PRICE), 3) ELSE ITEM_QUANTITY END AS FLOAT64) AS cantidad_o_peso,
    CAST(ITEM_UNIT_PRICE AS FLOAT64) precio_unit,
    CAST(ITEM_TOTAL_PRICE AS FLOAT64) monto_total,
    'supermarket_receipts' as extraido_de,
    CONCAT(CAST(s3_key AS STRING), '|', CAST(ITEM_NAME AS STRING)) AS transaction_key,
    SAFE_CAST(NULLIF(TRIM(CAST(processed_at AS STRING)), '') AS TIMESTAMP) as extraido_en,
    'gasto' AS tipo_movimiento
  FROM hazel-pillar-400222.PRD.supermarket_receipts
  GROUP BY ALL
)
,

-- Transfers from the bank into the own Mercado Pago account: the same amount arrives there within a day.
propias AS (
  SELECT DISTINCT t.transaction_key
  FROM base t
  JOIN base m
    ON m.extraido_de = 'mp_data' AND m.tipo_movimiento = 'ingreso' AND t.divisa = m.divisa
   AND ABS(t.monto_total - m.monto_total) < 0.01
   AND ABS(DATE_DIFF(DATE(t.fecha), DATE(m.fecha), DAY)) <= 1
  WHERE t.extraido_de = 'bank_transfers' AND t.monto_total >= 1000
)
,

-- Reglas "empieza con" (match_type regex) de dim_comercio_mapping. Se resuelven una vez por nombre
-- (no por fila), así un gasto nunca se duplica aunque coincidan varias reglas: gana la de mayor
-- prioridad y, si empatan, la más específica. El nombre se compara igual que en la carga:
-- sin acentos, en mayúsculas y solo letras y números.
reglas AS (
  SELECT flow, match_value, comercio_depurado, categoria, IFNULL(prioridad, 0) AS prioridad
  FROM hazel-pillar-400222.PRD.dim_comercio_mapping
  WHERE LOWER(match_type) = 'regex'
    AND IFNULL(activo, TRUE) = TRUE
    AND IFNULL(review_status, 'confirmed') IN ('confirmed', 'corrected', 'manual', 'auto_applied')
    AND NULLIF(TRIM(match_value), '') IS NOT NULL
),
nombres AS (
  SELECT DISTINCT extraido_de AS flow, comercio
  FROM base
  WHERE NULLIF(TRIM(comercio), '') IS NOT NULL
),
nombres_regla AS (
  SELECT
    n.flow,
    n.comercio,
    ARRAY_AGG(STRUCT(r.comercio_depurado AS comercio, r.categoria AS categoria)
              ORDER BY r.prioridad DESC, LENGTH(r.match_value) DESC, r.match_value LIMIT 1)[OFFSET(0)] AS hit
  FROM nombres n
  JOIN reglas r
    ON r.flow = n.flow
   AND SAFE.REGEXP_CONTAINS(REGEXP_REPLACE(NORMALIZE(UPPER(n.comercio), NFKD), r'[^A-Z0-9]+', ''), r.match_value)
  GROUP BY n.flow, n.comercio
)

SELECT
  r.* EXCEPT (tipo_final, bruto, td_comercio, td_categoria, td_reintegro, td_detalles, td_actualizado, td_actualizado_por) REPLACE (
    -- Lo corregido a mano (transaction_details) manda sobre lo que se leyó.
    COALESCE(r.td_comercio, r.comercio) AS comercio,
    COALESCE(r.td_categoria, r.categoria) AS categoria,
    -- Only spending stays positive, so every sum of positive amounts is a sum of expenses.
    -- Lo que te devolvieron (reintegro) baja el gasto; un reintegro nunca lo deja negativo.
    IF(r.tipo_final = 'gasto',
       IF(r.bruto > 0, GREATEST(r.bruto - IFNULL(r.td_reintegro, 0), 0), r.bruto),
       -ABS(r.monto_total)) AS monto_total,
    r.tipo_final AS tipo_movimiento
  ),
  r.td_comercio AS comercio_manual,
  r.td_categoria AS categoria_manual,
  r.td_detalles AS detalles,
  r.td_actualizado AS detalles_actualizado_en,
  r.td_actualizado_por AS detalles_actualizado_por,
  CURRENT_TIMESTAMP() AS actualizado_en,
  IF(r.tipo_final = 'gasto', r.bruto, NULL) AS monto_bruto,
  r.td_reintegro AS reintegro
FROM (
  SELECT
    b.*,
    COALESCE(td.tipo_movimiento, IF(p.transaction_key IS NULL, b.tipo_movimiento, 'transferencia propia')) AS tipo_final,
    -- A refund stays negative; only a row corrected into an expense is turned positive.
    IF(b.tipo_movimiento = 'gasto', b.monto_total, ABS(b.monto_total)) AS bruto,
    td.comercio AS td_comercio,
    td.categoria AS td_categoria,
    td.reintegro AS td_reintegro,
    td.detalles AS td_detalles,
    td.updated_at AS td_actualizado,
    td.updated_by AS td_actualizado_por,
    nr.hit.comercio AS comercio_regla,
    nr.hit.categoria AS categoria_regla
  FROM base b
  LEFT JOIN propias p
    ON b.extraido_de = 'bank_transfers' AND p.transaction_key = b.transaction_key
  LEFT JOIN hazel-pillar-400222.PRD.transaction_details td
    ON td.extraido_de = b.extraido_de
    AND td.transaction_key = b.transaction_key
  LEFT JOIN nombres_regla nr
    ON nr.flow = b.extraido_de
    AND nr.comercio = b.comercio
) r;
