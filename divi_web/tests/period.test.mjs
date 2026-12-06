import test from 'node:test'
import assert from 'node:assert/strict'
import { shiftMonth, clampPeriod, periodTitle } from '../src/period.ts'

test('los meses cruzan de año', () => {
  assert.equal(shiftMonth('2026-01', -1), '2025-12')
  assert.equal(shiftMonth('2026-12', 1), '2027-01')
})

test('un rango queda ordenado y de hasta 24 meses', () => {
  assert.deepEqual(clampPeriod({ from: '2026-05', to: '2026-02' }, 'from'), { from: '2026-05', to: '2026-05' })
  assert.deepEqual(clampPeriod({ from: '2026-05', to: '2026-02' }, 'to'), { from: '2026-02', to: '2026-02' })
  assert.deepEqual(clampPeriod({ from: '2022-01', to: '2026-02' }, 'to'), { from: '2024-03', to: '2026-02' })
})

test('el título muestra un mes o un rango', () => {
  assert.equal(periodTitle({ from: '2026-03', to: '2026-03' }), 'Marzo 2026')
  assert.equal(periodTitle({ from: '2026-01', to: '2026-03' }), 'Enero 2026 a marzo 2026')
})
