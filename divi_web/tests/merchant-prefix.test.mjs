import test from 'node:test'
import assert from 'node:assert/strict'
import { guessPrefix, hasVariableId, normalizeName } from '../src/merchant-prefix.ts'

test('se queda con la parte fija del nombre, antes del id', () => {
  assert.equal(guessPrefix('CABIFY AR 2618VG0MYDVS'), 'CABIFY AR')
  assert.equal(guessPrefix('Cabify2648Vg27AKkJ'), 'Cabify')
  assert.equal(guessPrefix('Spotify P48F6416E5'), 'Spotify')
  assert.equal(guessPrefix('MERCADOLIBRE*1234567'), 'MERCADOLIBRE')
  assert.equal(guessPrefix('DISCO SM 049'), 'DISCO SM')
})

test('un nombre sin id queda igual', () => {
  assert.equal(guessPrefix('Netflix'), 'Netflix')
  assert.equal(guessPrefix('7Eleven'), '7Eleven')
  assert.equal(guessPrefix('YPF'), 'YPF')
  assert.equal(hasVariableId('Netflix'), false)
  assert.equal(hasVariableId('Cabify2648Vg27AKkJ'), true)
})

test('los nombres se comparan como en la carga', () => {
  assert.equal(normalizeName(' Cabify  AR-1 é'), 'CABIFYAR1E')
})
