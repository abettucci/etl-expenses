import { useEffect, useMemo, useRef, useState } from 'react'
import { isBalanceReport, monthlySummary, previousMonth, variation, type BalanceReport, type Metric } from './finance-summary'
import { incomeTypeLabel, isIncomeList, type IncomeList } from './income'
import { IncomeModal } from './income-modal'
import { ExportMenu, type ExportColumn } from './export-menu'
import { monthName, PageHead, shortDate } from './ui'

const money = new Intl.NumberFormat('es-AR', { style: 'currency', currency: 'ARS', maximumFractionDigits: 2 })
const cash = (value: number | null) => value === null ? 'Sin datos' : money.format(value)
const percent = (value: number | null) => value === null ? 'Sin base de ingresos' : `${value.toLocaleString('es-AR', { maximumFractionDigits: 1 })}%`
const BALANCE_EXPORT_COLUMNS: ExportColumn[] = [
  { key: 'month', label: 'Mes' }, { key: 'income', label: 'Ingresos' }, { key: 'expenses', label: 'Gastos' },
  { key: 'savings', label: 'Ahorro' }, { key: 'savings_rate', label: 'Ahorro %' }, { key: 'partial', label: 'Mes en curso' },
]
const labels: Record<Metric, string> = { income: 'Ingresos', expenses: 'Gastos', savings: 'Ahorro neto' }
type Api = (path: string, method?: string, body?: unknown) => Promise<unknown>

function Difference({ value, base }: { value: number | null; base: number | null }) {
  const delta = variation(value, base)
  return <span className="balance-difference">{delta ? `${delta.amount >= 0 ? '+' : '−'}${cash(Math.abs(delta.amount))} · ${delta.percent === null ? 'sin base porcentual' : `${delta.percent > 0 ? '+' : ''}${percent(delta.percent)}`}` : 'Sin comparación disponible'}</span>
}

export function FinancialBalance({ authenticated, api, onLogin, onConnections }: { authenticated: boolean; api: Api; onLogin: () => void; onConnections: () => void }) {
  const [report, setReport] = useState<BalanceReport | null>(null)
  const [selected, setSelected] = useState('')
  const [lookback, setLookback] = useState(6)
  const [status, setStatus] = useState<'loading' | 'ready' | 'error'>('loading')
  const [error, setError] = useState('')
  const [saving, setSaving] = useState(false)
  const [income, setIncome] = useState<IncomeList | null>(null)
  const [adding, setAdding] = useState(false)
  const [notice, setNotice] = useState('')
  const [withBanks, setWithBanks] = useState(true)
  const chosen = useRef('')  // The month in view survives switching the option on or off.
  const loadIncome = () => void api('/v1/finance/income-entries').then(result => { if (isIncomeList(result)) setIncome(result) }).catch(() => setIncome(null))
  async function load() {
    setStatus('loading'); setError('')
    loadIncome()
    try {
      const result = await api(`/v1/finance/balance?bank_income=${withBanks ? 1 : 0}`)
      if (!isBalanceReport(result)) throw new Error('El servicio devolvió un balance no válido. Intentá actualizar.')
      setReport(result); setSelected(current => result.months.some(row => row.month === current) ? current : result.months.at(-1)?.month || ''); setStatus('ready')
    } catch (failure) { setStatus('error'); setError(failure instanceof Error ? failure.message : 'No pudimos cargar tu balance.') }
  }
  useEffect(() => {
    let active = true
    setReport(null); setError(''); setNotice('')
    if (!authenticated) { setStatus('ready'); return }
    setStatus('loading')
    loadIncome()
    void api(`/v1/finance/balance?bank_income=${withBanks ? 1 : 0}`).then(result => {
      if (!active) return
      if (!isBalanceReport(result)) throw new Error('No pudimos validar los datos del balance.')
      setReport(result); setSelected(result.months.some(item => item.month === chosen.current) ? chosen.current : result.months.at(-1)?.month || ''); setStatus('ready')
    }).catch(failure => { if (active) { setStatus('error'); setError(failure instanceof Error ? failure.message : 'No pudimos cargar tu balance.') } })
    return () => { active = false }
  }, [authenticated, api, withBanks])
  chosen.current = selected || chosen.current
  const row = report?.months.find(item => item.month === selected)
  const summary = useMemo(() => monthlySummary(report?.months || [], selected, lookback), [report, selected, lookback])
  const previous = report?.months.find(item => item.month === previousMonth(selected))
  const chart = report?.months.filter(item => item.month <= selected).slice(-(lookback + 1)) || []
  const maximum = Math.max(...chart.flatMap(item => [item.income || 0, item.expenses || 0]), 1)
  async function remove(id: string, label: string) {
    if (!window.confirm(`¿Quitar ${label}?`)) return
    setSaving(true); setError(''); setNotice('')
    try { await api(`/v1/finance/income-entries/${selected}/${id}`, 'DELETE'); await load(); setNotice('Ingreso quitado.') }
    catch (failure) { setError(failure instanceof Error ? failure.message : 'No pudimos quitar el ingreso.') }
    finally { setSaving(false) }
  }
  const entries = income?.entries.filter(entry => entry.month === selected) ?? []
  const typedTotal = income?.monthly_totals.find(item => item.month === selected)
  return <div className="balance-page">
    <PageHead title="Balance mensual" description="Ingresos, gastos y ahorro de cada mes.">{authenticated && <><button className="primary" onClick={() => setAdding(true)}>Registrar ingreso</button><button className="outline" onClick={() => void load()} disabled={status === 'loading' || saving}>Actualizar</button></>}</PageHead>
    {report?.notice && <p className="workspace-hint">{report.notice}</p>}
    {authenticated && report?.bank_income?.available && <label className="member-check balance-banks"><input type="checkbox" checked={withBanks} onChange={event => setWithBanks(event.target.checked)} />Sumar a los ingresos lo que entró a Mercado Pago y al débito de Santander</label>}
    {authenticated && report?.bank_income && !report.bank_income.available && <p className="workspace-hint">No pudimos leer los ingresos de Mercado Pago y Santander ahora; el balance muestra solo lo que registraste.</p>}
    {!authenticated ? <section className="balance-panel"><h2>Tu balance es privado</h2><p>Ingresá para consultar tus gastos y registrar ingresos.</p><button className="primary" onClick={onLogin}>Ingresar</button></section> : <>
      {error && <div className="balance-error" role="alert"><p>{error}</p><button className="outline" onClick={onConnections}>Revisar conexiones</button></div>}{notice && <p role="status">{notice}</p>}
      {status === 'loading' && !report && <p role="status">Cargando tu balance…</p>}
      {report && row && <>
        <div className="balance-controls"><label>Mes<select value={selected} onChange={event => setSelected(event.target.value)} disabled={saving}>{[...report.months].reverse().map(item => <option key={item.month} value={item.month}>{monthName(item.month)}{item.partial ? report.notice ? ' · parcial' : ' · en curso' : ''}</option>)}</select></label><label>Promedios históricos<select value={lookback} onChange={event => setLookback(Number(event.target.value))}><option value={3}>Últimos 3 meses completos</option><option value={6}>Últimos 6 meses completos</option></select></label><small>Actualizado al {report.as_of} · ARS</small></div>
        {row.partial && <p className="balance-note">{report.notice ? 'Cobertura parcial: faltan fuentes de gasto. No calculamos variaciones contra un mes' : 'Mes en curso: son importes acumulados, no un cierre. No calculamos variaciones contra un mes'} completo.</p>}
        <div className="balance-metrics">{(['income', 'expenses', 'savings'] as Metric[]).map(metric => <article key={metric} className={metric === 'savings' && row.savings !== null && row.savings < 0 ? 'negative' : ''}><span>{labels[metric]}</span><strong>{cash(row[metric])}</strong><small>{metric === 'income' ? report.bank_income?.included ? 'Lo que registraste más lo recibido en Mercado Pago y Santander' : 'Suma de lo que registraste' : metric === 'expenses' ? report.notice ? 'Compras Santander importadas' : 'Gastos registrados' : 'Ingresos menos gastos registrados'}</small>{!row.partial && <Difference value={row[metric]} base={previous?.[metric] ?? null} />}</article>)}<article><span>Tasa de ahorro</span><strong>{row.savings_rate === null ? '—' : percent(row.savings_rate)}</strong><small>{row.income === null ? 'Falta registrar el ingreso mensual' : row.income === 0 ? 'No se divide por ingresos cero' : row.expenses === null ? 'Sin gastos registrados para calcular' : 'Ahorro neto / ingresos × 100'}</small>{!row.partial && row.savings_rate !== null && previous?.savings_rate != null && <small>{(row.savings_rate - previous.savings_rate).toFixed(1)} puntos porcentuales vs. mes anterior</small>}</article></div>
        <section className="balance-panel"><div className="balance-section-title"><h2>Promedio de meses anteriores</h2><span>Previos al mes seleccionado · sin meses en curso</span></div><div className="balance-averages">{(['income', 'expenses', 'savings'] as Metric[]).map(metric => <article key={metric}><span>Promedio de {labels[metric].toLowerCase()}</span><strong>{cash(summary[metric].value)}</strong><small>{summary[metric].count} de {summary.previous.length} meses con datos</small>{!row.partial && <><small>Mes seleccionado vs. promedio</small><Difference value={row[metric]} base={summary[metric].value} /></>}</article>)}<article><span>Tasa histórica ponderada</span><strong>{summary.savingsRate === null ? '—' : percent(summary.savingsRate)}</strong><small>{summary.rateCount} meses con ingresos y gastos · suma de ahorro / suma de ingresos</small></article></div></section>
        <div className="balance-details"><section className="balance-panel"><h2>Ingresos y gastos por mes</h2><p className="balance-legend"><span><i style={{ background: 'var(--accent)' }} />Ingresos</span><span><i style={{ background: 'var(--s3)' }} />Gastos</span></p><div className="balance-chart">{chart.map(item => <div key={item.month}><b>{monthName(item.month)}{item.partial ? ' *' : ''}</b><div>{(['income', 'expenses'] as const).map(metric => <div className={`balance-track ${metric}`} key={metric}><i style={{ width: `${(item[metric] || 0) / maximum * 100}%` }} /><span>{labels[metric]}: {cash(item[metric])}</span></div>)}</div></div>)}</div></section><section className="balance-panel"><div className="card-head"><h2>Ingresos de {monthName(selected)}</h2><button className="text-link" onClick={() => setAdding(true)}>Agregar</button></div>
            {report.bank_income?.included && (row.income_banks?.mercado_pago || row.income_banks?.santander) ? <ul className="list">
              {row.income_banks?.mercado_pago ? <li><span className="row-main"><b>Recibido en Mercado Pago</b><small>Sin contar lo que viene de tu cuenta Santander</small></span><strong>{cash(row.income_banks.mercado_pago)}</strong></li> : null}
              {row.income_banks?.santander ? <li><span className="row-main"><b>Recibido en el débito de Santander</b></span><strong>{cash(row.income_banks.santander)}</strong></li> : null}
            </ul> : null}
            {entries.length === 0 && !typedTotal ? <p className="data-empty">Sin ingresos cargados a mano en este mes.</p> : <ul className="list">
              {typedTotal && <li><span className="row-main"><b>Total del mes cargado a mano</b><small>Anterior a la carga por ingreso</small></span><strong>{cash(typedTotal.amount)}</strong><button className="text-link" disabled={saving} onClick={() => void remove('total', 'el total cargado a mano')}>Quitar</button></li>}
              {entries.map(entry => <li key={entry.id}><span className="row-main"><b>{entry.description || incomeTypeLabel(entry.type)}</b><small>{shortDate(entry.date)} · {incomeTypeLabel(entry.type)}</small></span><strong>{cash(entry.amount)}</strong>{entry.source === 'payslip' ? <small>Se borra desde Sueldo</small> : <button className="text-link" disabled={saving} onClick={() => void remove(entry.id, 'este ingreso')}>Quitar</button>}</li>)}
            </ul>}
          </section></div>
        <section className="balance-panel balance-table"><div className="balance-section-title"><h2>Historial y variaciones mensuales</h2><ExportMenu title="Balance mensual" filename="balance-mensual" columns={BALANCE_EXPORT_COLUMNS} rows={report.months as unknown as Record<string, unknown>[]} /></div><table><caption>Las variaciones se calculan solo entre meses cerrados consecutivos con datos. Ahorro negativo significa déficit.</caption><thead><tr><th>Mes</th><th>Ingresos / variación</th><th>Gastos / variación</th><th>Ahorro / variación</th><th>% ahorro</th></tr></thead><tbody>{chart.map((item) => { const index = report.months.indexOf(item); const prior = report.months[index - 1]; return <tr key={item.month}><th>{monthName(item.month)}{item.partial ? ' *' : ''}</th>{(['income', 'expenses', 'savings'] as Metric[]).map(metric => <td key={metric}>{cash(item[metric])}{!item.partial && <Difference value={item[metric]} base={prior?.[metric] ?? null} />}</td>)}<td>{item.savings_rate === null ? '—' : percent(item.savings_rate)}</td></tr> })}</tbody></table></section>
        <p className="balance-note">Gastos: solo movimientos importados expresados en ARS o convertidos a ARS por el modelo existente. No se suman gastos de grupos por separado para evitar duplicarlos. Los meses sin registros no se suponen de gasto cero; ingresos faltantes no se suponen cero. El ahorro es un saldo de flujo registrado, no el saldo bancario ni un rendimiento de inversión.</p>
      </>}
    </>}
    {adding && <IncomeModal api={api} close={() => setAdding(false)} onSaved={() => void load()} />}
  </div>
}
