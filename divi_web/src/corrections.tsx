import { useEffect, useRef, useState, type FormEvent } from 'react'
import { cash, Modal, PageHead, shortDate } from './ui'

type Api = (path: string, method?: string, body?: unknown) => Promise<any>
type Row = { source: string; key: string; date: string; merchant: string; raw_merchant: string; category: string; product: string; note: string; amount: number; currency: string; type: string; corrected: boolean }
type Result = { rows: Row[]; total: number; offset: number; page: number }
type Options = { merchants: string[]; categories: string[] }

export const SOURCE_NAMES: Record<string, string> = { bank_payments: 'Tarjeta Santander', bank_transfers: 'Transferencias Santander', mp_data: 'Mercado Pago', mp_transfer_data: 'Transferencias de MP', carrefour_data: 'Carrefour', supermarket_receipts: 'Tickets de súper' }
const TYPES = [['gasto', 'Gasto'], ['ingreso', 'Ingreso'], ['transferencia propia', 'Transferencia propia'], ['retiro', 'Retiro'], ['excluido', 'No contar']]
const id = (row: Row) => `${row.source}|${row.key}|${row.amount}`
const amountText = (row: Row) => row.currency === 'ARS' ? cash(Math.abs(row.amount)) : `${row.currency} ${Math.abs(row.amount).toLocaleString('es-AR', { maximumFractionDigits: 2 })}`

function EditModal({ rows, options, api, close, onSaved }: { rows: Row[]; options: Options; api: Api; close: () => void; onSaved: (message: string) => void }) {
  const one = rows.length === 1 ? rows[0] : null
  const [merchant, setMerchant] = useState('')
  const [category, setCategory] = useState('')
  const [type, setType] = useState('')
  const [note, setNote] = useState('')
  const [remember, setRemember] = useState(false)
  const [busy, setBusy] = useState(false)
  const [error, setError] = useState('')
  const items = rows.map(row => ({ source: row.source, key: row.key }))
  // A rule for future expenses needs one merchant text as it arrives from one source.
  const rule = rows.every(row => row.raw_merchant && row.raw_merchant === rows[0].raw_merchant && row.source === rows[0].source)

  async function send(path: string, body: unknown, message: string) {
    setBusy(true); setError('')
    try {
      await api(path, 'POST', body)
      if (remember && rule && category) {
        await api('/v1/finance/merchant-mapping/save', 'POST', { flow: rows[0].source, match_type: 'exact', raw_merchant: rows[0].raw_merchant, match_value: rows[0].raw_merchant, merchant: merchant || rows[0].merchant, category, subcategory: null, source: 'manual' })
      }
      onSaved(message); close()
    } catch (failure) { setError(failure instanceof Error ? failure.message : 'No pudimos guardar.'); setBusy(false) }
  }
  function save(event: FormEvent) {
    event.preventDefault()
    if (!merchant.trim() && !category.trim() && !type && !note.trim()) { setError('Completá al menos un campo.'); return }
    void send('/v1/finance/corrections', { items, changes: { merchant, category, type, note } }, `${rows.length === 1 ? 'Movimiento corregido' : `${rows.length} movimientos corregidos`}.`)
  }

  return <Modal title={one ? 'Corregir movimiento' : `Corregir ${rows.length} movimientos`}
    subtitle={one ? `${shortDate(one.date)} · ${amountText(one)} · ${SOURCE_NAMES[one.source] ?? one.source}` : 'Lo que dejes vacío no cambia.'} close={close}>
    <form className="stack" onSubmit={save}>
      <label>Comercio<input list="fix-merchants" value={merchant} onChange={e => setMerchant(e.target.value)} placeholder={one ? one.merchant : 'Sin cambios'} maxLength={120} autoFocus /></label>
      <label>Categoría<input list="fix-categories" value={category} onChange={e => setCategory(e.target.value)} placeholder={one ? one.category : 'Sin cambios'} maxLength={60} /></label>
      <label>Tipo<select value={type} onChange={e => setType(e.target.value)}><option value="">{one ? `Sin cambios (${one.type})` : 'Sin cambios'}</option>{TYPES.map(([value, label]) => <option key={value} value={value}>{label}</option>)}</select></label>
      <label>Nota<input value={note} onChange={e => setNote(e.target.value)} placeholder={one?.note || 'Opcional'} maxLength={200} /></label>
      <datalist id="fix-merchants">{options.merchants.map(value => <option key={value} value={value} />)}</datalist>
      <datalist id="fix-categories">{options.categories.map(value => <option key={value} value={value} />)}</datalist>
      {rule && <label className="member-check"><input type="checkbox" checked={remember} onChange={e => setRemember(e.target.checked)} disabled={!category.trim()} />Usar esta categoría también en los próximos gastos de «{rows[0].raw_merchant}»</label>}
      {error && <p className="form-error" role="alert">{error}</p>}
      <div className="modal-actions">
        {rows.some(row => row.corrected) && <button type="button" className="text-link" disabled={busy} onClick={() => void send('/v1/finance/corrections/revert', { items }, 'Corrección deshecha.')}>Deshacer corrección</button>}
        <button type="button" className="outline" onClick={close}>Cancelar</button>
        <button type="submit" className="primary" disabled={busy}>{busy ? 'Guardando…' : 'Guardar'}</button>
      </div>
    </form>
  </Modal>
}

export function Corrections({ authenticated, api, onLogin }: { authenticated: boolean; api: Api; onLogin: () => void }) {
  const [q, setQ] = useState('')
  const [month, setMonth] = useState('')
  const [source, setSource] = useState('')
  const [missing, setMissing] = useState('')
  const [offset, setOffset] = useState(0)
  const [result, setResult] = useState<Result | null>(null)
  const [options, setOptions] = useState<Options>({ merchants: [], categories: [] })
  const [picked, setPicked] = useState<Map<string, Row>>(new Map())
  const [editing, setEditing] = useState<Row[] | null>(null)
  const [error, setError] = useState('')
  const [notice, setNotice] = useState('')
  const [loading, setLoading] = useState(false)
  const [reload, setReload] = useState(0)
  const request = useRef(0)

  useEffect(() => {
    if (!authenticated) return
    void api('/v1/finance/merchant-mapping/options').then(value => setOptions({ merchants: value?.merchants ?? [], categories: value?.categories ?? [] })).catch(() => { /* Typing still works without suggestions. */ })
  }, [authenticated, api])
  useEffect(() => {
    if (!authenticated) return
    const current = ++request.current
    // Search as you type, without one request per key.
    const timer = window.setTimeout(() => {
      setLoading(true); setError('')
      const query = new URLSearchParams({ q, month, source, missing, offset: String(offset) })
      void api(`/v1/finance/corrections?${query}`).then(value => { if (current === request.current) setResult(value as Result) })
        .catch(failure => { if (current === request.current) setError(failure instanceof Error ? failure.message : 'No pudimos buscar.') })
        .finally(() => { if (current === request.current) setLoading(false) })
    }, 300)
    return () => window.clearTimeout(timer)
  }, [authenticated, api, q, month, source, missing, offset, reload])

  if (!authenticated) return <section className="card gate"><h1>Corregir datos</h1><p className="muted">Ingresá para ver tus movimientos.</p><button className="primary" onClick={onLogin}>Ingresar</button></section>
  const filter = (set: (value: string) => void) => (value: string) => { set(value); setOffset(0); setPicked(new Map()) }
  const toggle = (row: Row) => setPicked(current => { const next = new Map(current); if (next.has(id(row))) next.delete(id(row)); else next.set(id(row), row); return next })
  const rows = result?.rows ?? []
  const allPicked = rows.length > 0 && rows.every(row => picked.has(id(row)))

  return <div className="page">
    <PageHead title="Corregir datos" description="Cambiá el comercio, la categoría o el tipo de un movimiento. El dato original se conserva y podés deshacer." />
    <div className="data-filters">
      <label className="data-field wide-field"><span>Buscar</span><input type="search" value={q} onChange={e => filter(setQ)(e.target.value)} placeholder="Comercio, categoría, producto, nota o importe" maxLength={80} /></label>
      <label className="data-field"><span>Mes</span><input type="month" value={month} onChange={e => filter(setMonth)(e.target.value)} /></label>
      <label className="data-field"><span>Fuente</span><select value={source} onChange={e => filter(setSource)(e.target.value)}><option value="">Todas</option>{Object.entries(SOURCE_NAMES).map(([value, label]) => <option key={value} value={value}>{label}</option>)}</select></label>
      <div className="segmented fix-missing" role="group" aria-label="Datos faltantes">
        {([['', 'Todos'], ['categoria', 'Sin categoría'], ['comercio', 'Sin comercio']] as const).map(([value, label]) => <button key={value} type="button" aria-pressed={missing === value} onClick={() => filter(setMissing)(value)}>{label}</button>)}
      </div>
    </div>
    {notice && <p className="alert-message" role="status">{notice}</p>}
    {error && <p className="balance-error" role="alert">{error}<button className="outline" onClick={() => setReload(n => n + 1)}>Reintentar</button></p>}
    <section className="data-card" aria-busy={loading}>
      <div className="data-toolbar">
        <span>{result ? `${result.total.toLocaleString('es-AR')} movimientos` : 'Buscando…'}</span>
        {picked.size > 0 && <div className="page-actions"><button className="text-link" onClick={() => setPicked(new Map())}>Quitar selección</button><button className="primary" onClick={() => setEditing([...picked.values()])}>Corregir {picked.size} seleccionado{picked.size === 1 ? '' : 's'}</button></div>}
      </div>
      <div className="data-table-wrap"><table className="data-table fix-table">
        <thead><tr><th><input type="checkbox" aria-label="Seleccionar todos" checked={allPicked} onChange={() => setPicked(current => { const next = new Map(current); rows.forEach(row => allPicked ? next.delete(id(row)) : next.set(id(row), row)); return next })} /></th>
          <th>Fecha</th><th>Comercio</th><th>Categoría</th><th className="num">Monto</th><th>Tipo</th><th>Fuente</th><th><span className="sr-only">Editar</span></th></tr></thead>
        <tbody>{rows.map(row => <tr key={id(row)} className="clickable" onDoubleClick={() => setEditing([row])}>
          <td><input type="checkbox" aria-label={`Seleccionar ${row.merchant}`} checked={picked.has(id(row))} onChange={() => toggle(row)} /></td>
          <td>{shortDate(row.date)} {row.date.slice(0, 4)}</td>
          <td className="detail-merchant">{row.merchant}{row.corrected && <span className="pill">corregido</span>}{(row.product || row.note) && <small>{[row.product, row.note].filter(Boolean).join(' · ')}</small>}</td>
          <td>{row.category}</td><td className="num">{amountText(row)}</td><td>{row.type}</td><td>{SOURCE_NAMES[row.source] ?? row.source}</td>
          <td><button className="text-link" onClick={() => setEditing([row])}>Editar</button></td></tr>)}</tbody></table></div>
      {result && rows.length === 0 && <p className="data-empty">No hay movimientos con esos filtros.</p>}
      {result && result.total > result.page && <div className="data-pager"><span>{result.offset + 1}–{result.offset + rows.length} de {result.total.toLocaleString('es-AR')}</span>
        <div><button className="outline" disabled={offset === 0} onClick={() => setOffset(Math.max(0, offset - result.page))}>Anterior</button><button className="outline" disabled={offset + result.page >= result.total} onClick={() => setOffset(offset + result.page)}>Siguiente</button></div></div>}
    </section>
    {editing && <EditModal rows={editing} options={options} api={api} close={() => setEditing(null)} onSaved={message => { setNotice(message); setPicked(new Map()); setReload(n => n + 1) }} />}
  </div>
}
