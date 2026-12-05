import { useEffect, useState } from 'react'
import { isBalanceReport, type BalanceReport } from './finance-summary'
import { incomeTypeLabel, isIncomeList, type IncomeList } from './income'
import { IncomeModal } from './income-modal'
import { CaptureTab } from './capture'
import { cash, Modal, monthName, PageHead, shortDate } from './ui'

type Api = (path: string, method?: string, body?: unknown) => Promise<any>
type Group = { group_id: string; name: string; currency: string; kind?: string }

export function UnifiedDashboard({ authenticated, api, groups, groupsStatus, onLogin, onBalance, onGroups, onExpense, onConnections }: { authenticated: boolean; api: Api; groups: Group[]; groupsStatus: 'loading' | 'ready' | 'error'; onLogin: () => void; onBalance: () => void; onGroups: (id?: string) => void; onExpense: () => void; onConnections: () => void }) {
  const [report, setReport] = useState<BalanceReport | null>(null)
  const [income, setIncome] = useState<IncomeList | null>(null)
  const [loading, setLoading] = useState(false)
  const [error, setError] = useState('')
  const [reload, setReload] = useState(0)
  const [modal, setModal] = useState<'income' | 'expense' | null>(null)
  useEffect(() => {
    let active = true
    if (!authenticated) return
    setLoading(true); setError('')
    void api('/v1/finance/balance').then(result => { if (!active) return; if (!isBalanceReport(result)) throw new Error('No pudimos validar tu balance.'); setReport(result) })
      .catch(failure => { if (active) setError(failure instanceof Error ? failure.message : 'No pudimos cargar tu balance.') })
      .finally(() => { if (active) setLoading(false) })
    void api('/v1/finance/income-entries').then(result => { if (active && isIncomeList(result)) setIncome(result) }).catch(() => { /* The balance message already explains access problems. */ })
    return () => { active = false }
  }, [authenticated, api, reload])

  if (!authenticated) return <section className="card gate"><h1>Ingresá a tu cuenta</h1><p className="muted">Tu resumen y tus grupos son privados.</p><button className="primary" onClick={onLogin}>Ingresar</button></section>
  const current = report?.months.at(-1)
  const chart = report?.months.slice(-6) ?? []
  const maximum = Math.max(...chart.flatMap(row => [row.income ?? 0, row.expenses ?? 0]), 1)
  const value = (amount: number | null | undefined) => loading && !report ? '…' : cash(amount)

  return <div className="page">
    <PageHead title="Inicio" description={current ? `${monthName(current.month)}${current.partial ? ', mes en curso' : ''}` : undefined}>
      <button className="primary" onClick={() => setModal('income')}>Registrar ingreso</button>
      <button className="outline" onClick={() => setModal('expense')}>Cargar gasto</button>
      <button className="outline" onClick={onExpense}>Gasto compartido</button>
    </PageHead>
    {error && <div className="balance-error" role="alert">{error}<button className="outline" onClick={onConnections}>Revisar conexiones</button></div>}
    {report?.notice && <p className="workspace-hint">{report.notice}</p>}
    <section className="stats" aria-label="Resumen del mes">
      <article><span>Ingresos</span><strong>{value(current?.income)}</strong>{current && current.income === null && <button className="text-link" onClick={() => setModal('income')}>Todavía sin cargar</button>}</article>
      <article><span>Gastos</span><strong>{value(current?.expenses)}</strong></article>
      <article><span>Ahorro</span><strong className={(current?.savings ?? 0) < 0 ? 'debit' : ''}>{value(current?.savings)}</strong></article>
      <article><span>Tasa de ahorro</span><strong>{current?.savings_rate == null ? '—' : `${current.savings_rate.toLocaleString('es-AR', { maximumFractionDigits: 1 })}%`}</strong></article>
    </section>
    {chart.length > 0 && <section className="card">
      <div className="card-head"><h2>Últimos {chart.length} meses</h2><button className="text-link" onClick={onBalance}>Ver balance</button></div>
      <p className="balance-legend"><span><i style={{ background: 'var(--accent)' }} />Ingresos</span><span><i style={{ background: 'var(--s3)' }} />Gastos</span></p>
      <div className="month-chart">{chart.map(row => <div key={row.month}>
        <div className="month-bars">
          <i className="in" style={{ height: `${(row.income ?? 0) / maximum * 100}%` }} title={`Ingresos: ${cash(row.income)}`} />
          <i className="out" style={{ height: `${(row.expenses ?? 0) / maximum * 100}%` }} title={`Gastos: ${cash(row.expenses)}`} />
        </div>
        <span>{monthName(row.month).slice(0, 3)}{row.partial ? '*' : ''}</span>
        <span className="sr-only">Ingresos {cash(row.income)}, gastos {cash(row.expenses)}</span>
      </div>)}</div>
    </section>}
    <div className="two-col">
      <section className="card">
        <div className="card-head"><h2>Últimos ingresos</h2><button className="text-link" onClick={() => setModal('income')}>Agregar</button></div>
        {!income ? <p className="data-empty">{loading ? 'Cargando…' : 'No disponible.'}</p> : income.entries.length === 0 ? <p className="data-empty">Todavía no registraste ingresos.</p>
          : <ul className="list">{income.entries.slice(0, 5).map(entry => <li key={entry.id}><span className="row-main"><b>{entry.description || incomeTypeLabel(entry.type)}</b><small>{shortDate(entry.date)} · {incomeTypeLabel(entry.type)}</small></span><strong>{cash(entry.amount)}</strong></li>)}</ul>}
      </section>
      <section className="card">
        <div className="card-head"><h2>Grupos</h2><button className="text-link" onClick={() => onGroups()}>Ver todos</button></div>
        {groupsStatus === 'loading' ? <p className="data-empty">Cargando…</p> : groupsStatus === 'error' ? <p role="alert" className="data-empty">No pudimos cargar tus grupos.</p>
          : groups.length === 0 ? <><p className="data-empty">Todavía no tenés grupos.</p><button className="outline" onClick={() => onGroups()}>Crear grupo</button></>
          : <div>{groups.slice(0, 5).map(group => <button className="dashboard-group" key={group.group_id} onClick={() => onGroups(group.group_id)}><span>{group.name}<small>{group.kind === 'household' ? 'Convivencia' : 'Gastos compartidos'} · {group.currency}</small></span><span aria-hidden="true">›</span></button>)}</div>}
      </section>
    </div>
    {modal === 'income' && <IncomeModal api={api} close={() => setModal(null)} onSaved={() => setReload(n => n + 1)} />}
    {modal === 'expense' && <Modal wide title="Cargar gasto" subtitle="Con una foto del ticket o grabando un audio." close={() => { setModal(null); setReload(n => n + 1) }}><CaptureTab api={api} /></Modal>}
  </div>
}
