import { useState } from 'react'
import { ChevronLeft, ChevronRight } from 'lucide-react'
import { clampPeriod, currentMonth, monthTitle, shiftMonth, type Period } from './period'

const MONTHS_OFFERED = 36

export function PeriodPicker({ period, onChange }: { period: Period; onChange: (period: Period) => void }) {
  const now = currentMonth()
  const [range, setRange] = useState(period.from !== period.to)
  const options = Array.from({ length: MONTHS_OFFERED }, (_, i) => shiftMonth(now, -i))
  const select = (value: string, label: string, pick: (month: string) => void) => <select aria-label={label} value={value} onChange={event => pick(event.target.value)}>
    {options.map(month => <option key={month} value={month}>{monthTitle(month)}{month === now ? ' (en curso)' : ''}</option>)}
  </select>
  const step = (delta: number) => onChange({ from: shiftMonth(period.to, delta), to: shiftMonth(period.to, delta) })
  const last = shiftMonth(now, -1)
  const presets: [string, Period][] = [
    ['Últimos 3 meses', { from: shiftMonth(last, -2), to: last }],
    ['Últimos 6 meses', { from: shiftMonth(last, -5), to: last }],
    ['Últimos 12 meses', { from: shiftMonth(last, -11), to: last }],
    ['Este año', { from: `${now.slice(0, 4)}-01`, to: now }],
  ]
  return <section className="period-bar" aria-label="Período">
    <div className="segmented" role="group" aria-label="Ver por">
      <button type="button" aria-pressed={!range} onClick={() => { setRange(false); onChange({ from: period.to, to: period.to }) }}>Un mes</button>
      <button type="button" aria-pressed={range} onClick={() => { setRange(true); onChange({ from: shiftMonth(period.to, -2), to: period.to }) }}>Rango</button>
    </div>
    {!range ? <div className="period-step">
      <button type="button" className="outline" aria-label="Mes anterior" disabled={period.to <= options[options.length - 1]} onClick={() => step(-1)}><ChevronLeft size={16} /></button>
      {select(period.to, 'Mes', month => onChange({ from: month, to: month }))}
      <button type="button" className="outline" aria-label="Mes siguiente" disabled={period.to >= now} onClick={() => step(1)}><ChevronRight size={16} /></button>
    </div> : <>
      <div className="period-step">
        <span>Desde</span>{select(period.from, 'Desde', month => onChange(clampPeriod({ ...period, from: month }, 'from')))}
        <span>hasta</span>{select(period.to, 'Hasta', month => onChange(clampPeriod({ ...period, to: month }, 'to')))}
      </div>
      <div className="period-presets">{presets.map(([label, value]) => <button key={label} type="button"
        className={`outline export-btn ${period.from === value.from && period.to === value.to ? 'active-chip' : ''}`} onClick={() => onChange(value)}>{label}</button>)}</div>
    </>}
  </section>
}
