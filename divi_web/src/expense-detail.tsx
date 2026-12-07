import { useState } from 'react'
import { ExportMenu, type ExportColumn } from './export-menu'
import { cash, Modal, shortDate } from './ui'

export type DetailRow = { date: string; merchant: string; category: string; currency: string; amount: number; amount_ars: number; source_label: string; note: string }
export type Detail = { from: string; to: string; rows: DetailRow[]; sources: { label: string; amount_ars: number; count: number; share: number }[]; total_ars: number; truncated: boolean }
export type DetailFilter = { title: string; category?: string; source?: string }

const COLUMNS: ExportColumn[] = [
  { key: 'date', label: 'Fecha' }, { key: 'merchant', label: 'Comercio' }, { key: 'category', label: 'Categoría' },
  { key: 'amount', label: 'Monto' }, { key: 'currency', label: 'Divisa' }, { key: 'amount_ars', label: 'En pesos' },
  { key: 'source_label', label: 'Fuente' }, { key: 'note', label: 'Detalle' },
]

export function isDetail(value: unknown): value is Detail {
  const detail = value as Detail
  return Boolean(detail) && Array.isArray(detail.rows) && Array.isArray(detail.sources)
}

export function SourceBreakdown({ detail, onOpen }: { detail: Detail; onOpen: (filter: DetailFilter) => void }) {
  return <section className="insight-card">
    <div className="card-head"><h2>De dónde sale el total</h2><strong>{cash(detail.total_ars)}</strong></div>
    {detail.sources.length === 0 ? <p className="insight-empty">Sin gastos en el período.</p> : <div className="source-rows">
      {detail.sources.map(source => <button type="button" className="source-row" key={source.label} onClick={() => onOpen({ title: source.label, source: source.label })}>
        <span>{source.label}<small>{source.count} movimiento{source.count === 1 ? '' : 's'}</small></span>
        <i><em style={{ width: `${source.share * 100}%` }} /></i>
        <b>{(source.share * 100).toLocaleString('es-AR', { maximumFractionDigits: 0 })}%</b>
        <strong>{cash(source.amount_ars)}</strong>
      </button>)}
    </div>}
  </section>
}

export function DetailModal({ detail, filter, period, close }: { detail: Detail; filter: DetailFilter; period: string; close: () => void }) {
  const [sort, setSort] = useState<'amount' | 'date'>('amount')
  const rows = detail.rows
    .filter(row => (!filter.category || row.category === filter.category) && (!filter.source || row.source_label === filter.source))
    .sort((a, b) => sort === 'amount' ? b.amount_ars - a.amount_ars : b.date.localeCompare(a.date))
  const total = rows.reduce((sum, row) => sum + row.amount_ars, 0)
  return <Modal wide title={filter.title} subtitle={`${period} · ${rows.length} movimiento${rows.length === 1 ? '' : 's'} · ${cash(total)}`} close={close}>
    <div className="card-head">
      <div className="segmented" role="group" aria-label="Ordenar">
        <button type="button" aria-pressed={sort === 'amount'} onClick={() => setSort('amount')}>Mayor primero</button>
        <button type="button" aria-pressed={sort === 'date'} onClick={() => setSort('date')}>Más reciente</button>
      </div>
      <ExportMenu title={filter.title} filename={`detalle-${detail.from}_${detail.to}`} columns={COLUMNS} rows={rows as unknown as Record<string, unknown>[]} />
    </div>
    {detail.truncated && <p className="alert-warn">El período tiene más movimientos de los que se muestran. Elegí un rango más corto.</p>}
    {rows.length === 0 ? <p className="data-empty">Sin movimientos.</p> : <div className="data-table-wrap detail-table"><table className="data-table">
      <thead><tr><th>Fecha</th><th>Comercio</th><th className="num">Monto</th><th>Fuente</th></tr></thead>
      <tbody>{rows.map((row, i) => <tr key={i}>
        <td>{shortDate(row.date)}</td>
        <td className="detail-merchant">{row.merchant}{(row.note || !filter.category) && <small>{[filter.category ? '' : row.category, row.note].filter(Boolean).join(' · ')}</small>}</td>
        <td className="num">{cash(row.amount_ars)}{row.currency !== 'ARS' && <small>{row.currency} {row.amount.toLocaleString('es-AR', { maximumFractionDigits: 2 })}</small>}</td>
        <td>{row.source_label}</td></tr>)}</tbody></table></div>}
  </Modal>
}
