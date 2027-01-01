import { useEffect, useRef, useState, type FormEvent } from 'react'
import { ArrowDown, ArrowUp, ChevronsUpDown } from 'lucide-react'
import { cash, Modal, PageHead, shortDate } from './ui'

type Api = (path: string, method?: string, body?: unknown) => Promise<any>
type Row = { source: string; key: string; date: string; merchant: string; raw_merchant: string; category: string; product: string; note: string; amount: number; currency: string; type: string; corrected: boolean; gross?: number | null; reimbursed?: number }
type Result = { rows: Row[]; total: number; offset: number; page: number }
type Options = { merchants: string[]; categories: string[]; custom?: { merchants: string[]; categories: string[] } }
type Kind = 'category' | 'merchant'

const same = (a: string, b: string) => a.trim().toLocaleLowerCase('es') === b.trim().toLocaleLowerCase('es')

export const SOURCE_NAMES: Record<string, string> = { bank_payments: 'Tarjeta Santander', bank_transfers: 'Transferencias Santander', mp_data: 'Mercado Pago', mp_transfer_data: 'Transferencias de MP', carrefour_data: 'Carrefour', supermarket_receipts: 'Tickets de súper' }
const TYPES = [['gasto', 'Gasto'], ['ingreso', 'Ingreso'], ['transferencia propia', 'Transferencia propia'], ['retiro', 'Retiro'], ['excluido', 'No contar']]
type Sort = 'date' | 'merchant' | 'category' | 'amount' | 'type' | 'source'
const NO_FILTERS = { type: '', merchant: '', category: '', min: '', max: '' }
const id = (row: Row) => `${row.source}|${row.key}|${row.amount}`
const amountText = (row: Row) => row.currency === 'ARS' ? cash(Math.abs(row.amount)) : `${row.currency} ${Math.abs(row.amount).toLocaleString('es-AR', { maximumFractionDigits: 2 })}`

function EditModal({ rows, options, api, close, onSaved }: { rows: Row[]; options: Options; api: Api; close: () => void; onSaved: (message: string, seed?: Seed, openBulk?: boolean) => void }) {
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

  async function send(path: string, body: unknown, message: string, openBulk = false, asRule = false) {
    setBusy(true); setError('')
    try {
      await api(path, 'POST', body)
      if (remember && rule && category) {
        await api('/v1/finance/merchant-mapping/save', 'POST', { flow: rows[0].source, match_type: 'exact', raw_merchant: rows[0].raw_merchant, match_value: rows[0].raw_merchant, merchant: merchant || rows[0].merchant, category, subcategory: null, source: 'manual' })
      }
      // After classifying a movement, offer to do the same with the other pending ones that look like it.
      const text = rows[0].raw_merchant || rows[0].merchant
      onSaved(message, rule && (merchant.trim() || category.trim()) && text && text !== 'Sin comercio'
        ? { text: asRule ? guessPrefix(text) : text, merchant: merchant.trim(), category: category.trim(), prefix: asRule } : undefined, openBulk)
      // The lote opens on top of this dialog, which stays as it was so the other button can be used next.
      if (openBulk) setBusy(false); else close()
    } catch (failure) { setError(failure instanceof Error ? failure.message : 'No pudimos guardar.'); setBusy(false) }
  }
  function save(event: FormEvent | null, openBulk = false, asRule = false) {
    event?.preventDefault()
    if (!merchant.trim() && !category.trim() && !type && !note.trim()) { setError('Completá al menos un campo.'); return }
    void send('/v1/finance/corrections', { items, changes: { merchant, category, type, note } }, `${rows.length === 1 ? 'Movimiento corregido' : `${rows.length} movimientos corregidos`}.`, openBulk, asRule)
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
      {[[merchant, options.merchants, 'el comercio'], [category, options.categories, 'la categoría']].map(([value, list, noun]) => {
        const typed = (value as string).trim()
        return typed && !(list as string[]).some(item => same(item, typed)) ? <p key={noun as string} className="alert-note">Al guardar se crea {noun as string} «{typed}».</p> : null
      })}
      {rule && <label className="member-check"><input type="checkbox" checked={remember} onChange={e => setRemember(e.target.checked)} disabled={!category.trim()} />Usar esta categoría también en los próximos gastos de «{rows[0].raw_merchant}»</label>}
      {rule && merchant.trim() && rows[0].raw_merchant && <button type="button" className="outline bulk-offer" disabled={busy} onClick={() => save(null, true, true)}>Guardar y crear regla: nombres que empiezan con «{guessPrefix(rows[0].raw_merchant)}» → {merchant.trim()}</button>}
      {rule && (rows[0].raw_merchant || rows[0].merchant) !== 'Sin comercio' && <button type="button" className="outline bulk-offer" disabled={busy || (!merchant.trim() && !category.trim())} onClick={() => save(null, true)}>Guardar y mapear pendientes de «{rows[0].raw_merchant || rows[0].merchant}» en lote</button>}
      {error && <p className="form-error" role="alert">{error}</p>}
      <div className="modal-actions">
        {one && one.reimbursed ? <button type="button" className="text-link" disabled={busy} onClick={() => void send('/v1/finance/corrections/reimbursement', { source: one.source, key: one.key, amount: 0 }, 'Reintegro quitado.')}>Quitar reintegro</button> : null}
        {rows.some(row => row.corrected) && <button type="button" className="text-link" disabled={busy} onClick={() => void send('/v1/finance/corrections/revert', { items }, 'Corrección deshecha.')}>Deshacer corrección</button>}
        <button type="button" className="outline" onClick={close}>Cancelar</button>
        <button type="submit" className="primary" disabled={busy}>{busy ? 'Guardando…' : 'Guardar'}</button>
      </div>
    </form>
  </Modal>
}

type Seed = { text: string; merchant: string; category: string; prefix?: boolean }
// Matches how the loader reads names: no accents, upper case, letters and digits only.
const normalizeName = (value: string) => value.normalize('NFKD').replace(/[\u0300-\u036f]/g, '').toUpperCase().replace(/[^A-Z0-9]+/g, '')
// "CABIFY AR 2618VG0MYDVS" -> "CABIFY AR": drop the trailing token that looks like a transaction id.
const guessPrefix = (raw: string) => { const parts = raw.trim().split(/\s+/); const last = parts[parts.length - 1] ?? ''; return parts.length > 1 && /\d/.test(last) && last.length >= 5 ? parts.slice(0, -1).join(' ') : raw.trim() }
type Candidate = { row: Row; merchant: string; category: string }
type Applied = Candidate & { at: number }

// Applies one classification to every pending movement that matches a text, a few at a time,
// showing each one as it is corrected, and ending with the list of what changed.
function BulkModal({ seed, options, api, close, onDone }: { seed: Seed | null; options: Options; api: Api; close: () => void; onDone: () => void }) {
  const [text, setText] = useState(seed?.text ?? '')
  const [merchant, setMerchant] = useState(seed?.merchant ?? '')
  const [category, setCategory] = useState(seed?.category ?? '')
  const [phase, setPhase] = useState<'form' | 'review' | 'running' | 'done'>('form')
  const [found, setFound] = useState<Candidate[]>([])
  const [skip, setSkip] = useState<Set<string>>(new Set())
  const [applied, setApplied] = useState<Applied[]>([])
  const [failed, setFailed] = useState('')
  const [busy, setBusy] = useState(false)
  const [error, setError] = useState('')
  const [capped, setCapped] = useState(false)
  const [saveRule, setSaveRule] = useState(true)
  const stop = useRef(false)
  const prefix = Boolean(seed?.prefix)
  const chosen = found.filter(item => !skip.has(id(item.row)))

  async function search(event: FormEvent) {
    event.preventDefault(); setError('')
    if (!text.trim()) { setError('Escribí el texto que tienen en común, por ejemplo el nombre del comercio.'); return }
    if (!merchant.trim() && !category.trim()) { setError('Completá el comercio, la categoría o las dos.'); return }
    setBusy(true)
    try {
      const rows: Row[] = []
      let total = 0
      do {
        const params: Record<string, string> = prefix ? { starts: text.trim(), type: 'gasto' } : { q: text.trim(), missing: 'any', type: 'gasto' }
        const result: Result = await api(`/v1/finance/corrections?${new URLSearchParams({ ...params, offset: String(rows.length) })}`)
        total = result.total; rows.push(...result.rows)
        if (!result.rows.length) break
      } while (rows.length < total && rows.length < 500)
      setCapped(total > rows.length)
      // Pending mode only fills in what is missing. Prefix mode renames the merchant, whatever it was.
      // Nothing already corrected by hand is touched.
      const list = rows.filter(row => !row.corrected).map(row => ({
        row, merchant: merchant.trim() && (prefix ? row.merchant !== merchant.trim() : row.merchant === 'Sin comercio') ? merchant.trim() : '',
        category: category.trim() && row.category === 'Sin categorizar' ? category.trim() : '',
      })).filter(item => item.merchant || item.category)
      setFound(list); setSkip(new Set()); setPhase('review')
    } catch (failure) { setError(failure instanceof Error ? failure.message : 'No pudimos buscar.') }
    finally { setBusy(false) }
  }

  async function run() {
    stop.current = false; setApplied([]); setFailed(''); setPhase('running')
    if (prefix && saveRule && category.trim()) {
      // The rule makes the loader apply the same name to the next movements; the list below fixes the existing ones.
      try {
        for (const flow of new Set(found.map(item => item.row.source))) {
          await api('/v1/finance/merchant-mapping/save', 'POST', { flow, match_type: 'regex', match_value: `^${normalizeName(text)}`, raw_merchant: text.trim(), merchant: merchant.trim(), category: category.trim(), subcategory: null, source: 'manual' })
        }
      } catch (failure) { setFailed(failure instanceof Error ? `No pudimos guardar la regla: ${failure.message}` : 'No pudimos guardar la regla.'); setPhase('done'); return }
    }
    const queue = [...chosen]
    while (queue.length && !stop.current) {
      // A few at a time with the same change; the list below fills in as each group is saved.
      const first = queue[0]
      const group = queue.filter(item => item.merchant === first.merchant && item.category === first.category).slice(0, 5)
      try {
        await api('/v1/finance/corrections', 'POST', { items: group.map(item => ({ source: item.row.source, key: item.row.key })), changes: { merchant: first.merchant, category: first.category } })
      } catch (failure) { setFailed(failure instanceof Error ? failure.message : 'No pudimos seguir.'); break }
      for (const item of group) { queue.splice(queue.indexOf(item), 1); setApplied(current => [...current, { ...item, at: Date.now() }]); await new Promise(resolve => setTimeout(resolve, 120)) }
    }
    setPhase('done'); onDone()
  }

  async function undo() {
    setBusy(true); setError('')
    try {
      for (let index = 0; index < applied.length; index += 100) {
        await api('/v1/finance/corrections/revert', 'POST', { items: applied.slice(index, index + 100).map(item => ({ source: item.row.source, key: item.row.key })) })
      }
      setApplied([]); setFailed(''); onDone(); close()
    } catch (failure) { setError(failure instanceof Error ? failure.message : 'No pudimos deshacer.') }
    finally { setBusy(false) }
  }

  const label = (item: Candidate) => [item.merchant && `${item.row.merchant} → ${item.merchant}`, item.category && `${item.row.category} → ${item.category}`].filter(Boolean).join(' · ')
  const progress = chosen.length ? Math.round(applied.length / chosen.length * 100) : 0

  return <Modal title={prefix ? 'Regla por comienzo del nombre' : 'Clasificar pendientes en lote'} subtitle={prefix ? 'Todos los movimientos cuyo nombre empiece igual pasan a llamarse como vos elijas.' : 'Completa el comercio y la categoría de los movimientos sin clasificar que coincidan.'} close={phase === 'running' ? () => { stop.current = true } : close}>
    {phase === 'form' && <form className="stack" onSubmit={event => void search(event)}>
      <label>{prefix ? 'Movimientos cuyo nombre empiece con' : 'Movimientos pendientes que contengan'}<input value={text} onChange={e => setText(e.target.value)} placeholder="Ej. DISCO" maxLength={80} autoFocus /></label>
      <label>Comercio<input list="bulk-merchants" value={merchant} onChange={e => setMerchant(e.target.value)} placeholder="Sin cambios" maxLength={120} /></label>
      <label>Categoría<input list="bulk-categories" value={category} onChange={e => setCategory(e.target.value)} placeholder="Sin cambios" maxLength={60} /></label>
      <datalist id="bulk-merchants">{options.merchants.map(value => <option key={value} value={value} />)}</datalist>
      <datalist id="bulk-categories">{options.categories.map(value => <option key={value} value={value} />)}</datalist>
      {prefix && <label className="member-check"><input type="checkbox" checked={saveRule && Boolean(category.trim())} disabled={!category.trim()} onChange={e => setSaveRule(e.target.checked)} />Guardar como regla para los próximos movimientos{category.trim() ? '' : ' (necesita una categoría)'}</label>}
      <p className="alert-note">{prefix ? 'Primero ves la lista y elegís cuáles. Se cambia el nombre del comercio; la categoría solo donde falta. Lo corregido a mano no se toca.' : 'Primero ves la lista y elegís cuáles. Solo se completan los datos que faltan (sin comercio o sin categoría); lo que ya tiene valor no se toca.'}</p>
      {error && <p className="form-error" role="alert">{error}</p>}
      <div className="modal-actions"><button type="button" className="outline" onClick={close}>Cancelar</button><button type="submit" className="primary" disabled={busy}>{busy ? 'Buscando…' : 'Buscar pendientes'}</button></div>
    </form>}
    {phase === 'review' && <div className="stack">
      <p><b>{chosen.length}</b> de {found.length} movimientos se van a corregir{capped ? ' (mostramos los primeros 500; podés repetirlo para el resto)' : ''}.</p>
      <ul className="bulk-list">{found.map(item => <li key={id(item.row)}><label><input type="checkbox" checked={!skip.has(id(item.row))}
        onChange={() => setSkip(current => { const next = new Set(current); if (next.has(id(item.row))) next.delete(id(item.row)); else next.add(id(item.row)); return next })} />
        <span><b>{item.row.raw_merchant || item.row.merchant}</b><small>{shortDate(item.row.date)} · {amountText(item.row)} · {label(item)}</small></span></label></li>)}
        {found.length === 0 && <li className="data-empty">{prefix ? 'No hay movimientos que empiecen con ese texto.' : 'No hay pendientes con ese texto.'}</li>}</ul>
      <div className="modal-actions"><button type="button" className="outline" onClick={() => setPhase('form')}>Volver</button>
        <button type="button" className="primary" disabled={!chosen.length} onClick={() => void run()}>Corregir {chosen.length}</button></div>
    </div>}
    {(phase === 'running' || phase === 'done') && <div className="stack">
      <div className="bulk-bar" role="progressbar" aria-valuenow={progress} aria-valuemin={0} aria-valuemax={100}><i style={{ width: `${progress}%` }} /></div>
      <p role="status">{phase === 'running' ? `Corrigiendo… ${applied.length} de ${chosen.length}` : `Se corrigieron ${applied.length} de ${chosen.length} movimientos.`}</p>
      {failed && <p className="form-error" role="alert">{failed} Se frenó; lo anterior quedó guardado.</p>}
      <ul className="bulk-list done">{applied.map(item => <li key={id(item.row)}><span>✓</span><span><b>{item.row.raw_merchant || item.row.merchant}</b><small>{shortDate(item.row.date)} · {amountText(item.row)} · {label(item)}</small></span></li>)}</ul>
      {error && <p className="form-error" role="alert">{error}</p>}
      <div className="modal-actions">
        {phase === 'running' ? <button type="button" className="outline" onClick={() => { stop.current = true }}>Detener</button>
          : <>{applied.length > 0 && <button type="button" className="text-link" disabled={busy} onClick={() => void undo()}>{busy ? 'Deshaciendo…' : 'Deshacer todo'}</button>}
            <button type="button" className="primary" onClick={close}>Listo</button></>}
      </div>
    </div>}
  </Modal>
}

function CreateModal({ start, options, api, close, onChanged }: { start: Kind; options: Options; api: Api; close: () => void; onChanged: () => void }) {
  const [kind, setKind] = useState<Kind>(start)
  const [name, setName] = useState('')
  const [busy, setBusy] = useState(false)
  const [error, setError] = useState('')
  const [done, setDone] = useState('')
  const all = kind === 'category' ? options.categories : options.merchants
  const mine = (kind === 'category' ? options.custom?.categories : options.custom?.merchants) ?? []
  const noun = kind === 'category' ? 'categoría' : 'comercio'

  async function send(path: string, value: string, message: string) {
    setBusy(true); setError(''); setDone('')
    try { await api(path, 'POST', { kind, name: value }); setName(''); setDone(message); onChanged() }
    catch (failure) { setError(failure instanceof Error ? failure.message : 'No pudimos guardar.') }
    finally { setBusy(false) }
  }
  function create(event: FormEvent) {
    event.preventDefault()
    const value = name.trim()
    if (!value) { setError('Escribí un nombre.'); return }
    if (all.some(item => same(item, value))) { setError(`Ya existe ${kind === 'category' ? 'esa categoría' : 'ese comercio'}.`); return }
    void send('/v1/finance/catalog', value, `Listo: «${value}» ya aparece al corregir.`)
  }

  return <Modal title="Crear categoría o comercio" subtitle="Queda disponible para elegir al corregir movimientos." close={close}>
    <form className="stack" onSubmit={create}>
      <div className="segmented" role="group" aria-label="Qué crear">
        {([['category', 'Categoría'], ['merchant', 'Comercio']] as const).map(([value, label]) => <button key={value} type="button" aria-pressed={kind === value} onClick={() => { setKind(value); setError(''); setDone('') }}>{label}</button>)}
      </div>
      <label>Nombre<input value={name} onChange={e => setName(e.target.value)} maxLength={kind === 'category' ? 60 : 120} placeholder={kind === 'category' ? 'Mascotas' : 'Veterinaria San Roque'} autoFocus /></label>
      {error && <p className="form-error" role="alert">{error}</p>}
      {done && <p className="alert-message" role="status">{done}</p>}
      {mine.length > 0 && <div><p className="alert-note">Creados a mano ({noun})</p><ul className="catalog-list">{mine.map(value => <li key={value}><span>{value}</span><button type="button" className="text-link" disabled={busy} onClick={() => void send('/v1/finance/catalog/delete', value, `Quitaste «${value}» de la lista.`)}>Quitar</button></li>)}</ul></div>}
      <div className="modal-actions">
        <button type="button" className="outline" onClick={close}>Cerrar</button>
        <button type="submit" className="primary" disabled={busy}>{busy ? 'Guardando…' : 'Crear'}</button>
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
  const [columns, setColumns] = useState(NO_FILTERS)
  const [sort, setSort] = useState<Sort>('date')
  const [dir, setDir] = useState<'asc' | 'desc'>('desc')
  const [result, setResult] = useState<Result | null>(null)
  const [options, setOptions] = useState<Options>({ merchants: [], categories: [] })
  const [picked, setPicked] = useState<Map<string, Row>>(new Map())
  const [editing, setEditing] = useState<Row[] | null>(null)
  const [error, setError] = useState('')
  const [notice, setNotice] = useState('')
  const [creating, setCreating] = useState<Kind | null>(null)
  const [bulk, setBulk] = useState<{ seed: Seed | null } | null>(null)
  const [offer, setOffer] = useState<Seed | null>(null)
  const [catalog, setCatalog] = useState(0)
  const [loading, setLoading] = useState(false)
  const [reload, setReload] = useState(0)
  const request = useRef(0)

  useEffect(() => {
    if (!authenticated) return
    void api('/v1/finance/merchant-mapping/options').then(value => setOptions({ merchants: value?.merchants ?? [], categories: value?.categories ?? [], custom: value?.custom })).catch(() => { /* Typing still works without suggestions. */ })
  }, [authenticated, api, catalog, reload])
  useEffect(() => {
    if (!authenticated) return
    const current = ++request.current
    // Search as you type, without one request per key.
    const timer = window.setTimeout(() => {
      setLoading(true); setError('')
      const query = new URLSearchParams({ q, month, source, missing, offset: String(offset), type: columns.type, merchant: columns.merchant,
        category: columns.category, min_amount: columns.min, max_amount: columns.max, sort, dir })
      void api(`/v1/finance/corrections?${query}`).then(value => { if (current === request.current) setResult(value as Result) })
        .catch(failure => { if (current === request.current) setError(failure instanceof Error ? failure.message : 'No pudimos buscar.') })
        .finally(() => { if (current === request.current) setLoading(false) })
    }, 300)
    return () => window.clearTimeout(timer)
  }, [authenticated, api, q, month, source, missing, offset, columns, sort, dir, reload])

  if (!authenticated) return <section className="card gate"><h1>Corregir datos</h1><p className="muted">Ingresá para ver tus movimientos.</p><button className="primary" onClick={onLogin}>Ingresar</button></section>
  const filter = (set: (value: string) => void) => (value: string) => { set(value); setOffset(0); setPicked(new Map()) }
  const setColumn = (key: keyof typeof NO_FILTERS) => (value: string) => { setColumns(current => ({ ...current, [key]: value })); setOffset(0); setPicked(new Map()) }
  const filtered = Object.values(columns).some(Boolean)
  // A first click sorts from the smallest or the oldest; dates and amounts start from the largest.
  const sortBy = (column: Sort) => { setDir(sort === column ? (dir === 'asc' ? 'desc' : 'asc') : column === 'date' || column === 'amount' ? 'desc' : 'asc'); setSort(column); setOffset(0) }
  const head = (column: Sort, label: string, className?: string) => <th className={className} aria-sort={sort === column ? (dir === 'asc' ? 'ascending' : 'descending') : 'none'}>
    <button type="button" className="sort-head" onClick={() => sortBy(column)}>{label}
      {sort === column ? (dir === 'asc' ? <ArrowUp size={13} /> : <ArrowDown size={13} />) : <ChevronsUpDown size={13} className="sort-idle" />}</button></th>
  const toggle = (row: Row) => setPicked(current => { const next = new Map(current); if (next.has(id(row))) next.delete(id(row)); else next.set(id(row), row); return next })
  const rows = result?.rows ?? []
  const allPicked = rows.length > 0 && rows.every(row => picked.has(id(row)))

  return <div className="page">
    <PageHead title="Corregir datos" description="Cambiá el comercio, la categoría o el tipo de un movimiento. El dato original se conserva y podés deshacer." />
    <div className="page-actions">
      <button type="button" className="outline" onClick={() => setCreating('category')}>Nueva categoría</button>
      <button type="button" className="outline" onClick={() => setCreating('merchant')}>Nuevo comercio</button>
      <button type="button" className="outline" onClick={() => setBulk({ seed: null })}>Clasificar pendientes en lote</button>
    </div>
    <div className="data-filters">
      <label className="data-field wide-field"><span>Buscar</span><input type="search" value={q} onChange={e => filter(setQ)(e.target.value)} placeholder="Comercio, categoría, producto, nota o importe" maxLength={80} /></label>
      <label className="data-field"><span>Mes</span><input type="month" value={month} onChange={e => filter(setMonth)(e.target.value)} /></label>
      <label className="data-field"><span>Fuente</span><select value={source} onChange={e => filter(setSource)(e.target.value)}><option value="">Todas</option>{Object.entries(SOURCE_NAMES).map(([value, label]) => <option key={value} value={value}>{label}</option>)}</select></label>
      <div className="segmented fix-missing" role="group" aria-label="Datos faltantes">
        {([['', 'Todos'], ['categoria', 'Sin categoría'], ['comercio', 'Sin comercio']] as const).map(([value, label]) => <button key={value} type="button" aria-pressed={missing === value} onClick={() => filter(setMissing)(value)}>{label}</button>)}
      </div>
    </div>
    {notice && <p className="alert-message" role="status">{notice}{offer && <> <button type="button" className="text-link" onClick={() => { setBulk({ seed: offer }); setOffer(null) }}>Aplicar a otros pendientes que se parezcan a «{offer.text}»</button></>}</p>}
    {error && <p className="balance-error" role="alert">{error}<button className="outline" onClick={() => setReload(n => n + 1)}>Reintentar</button></p>}
    <section className="data-card" aria-busy={loading}>
      <div className="data-toolbar">
        <span>{result ? `${result.total.toLocaleString('es-AR')} movimientos` : 'Buscando…'}{filtered && <button className="text-link" onClick={() => { setColumns(NO_FILTERS); setOffset(0) }}> · Quitar filtros de columnas</button>}</span>
        {picked.size > 0 && <div className="page-actions"><button className="text-link" onClick={() => setPicked(new Map())}>Quitar selección</button><button className="primary" onClick={() => setEditing([...picked.values()])}>Corregir {picked.size} seleccionado{picked.size === 1 ? '' : 's'}</button></div>}
      </div>
      <div className="data-table-wrap"><table className="data-table fix-table">
        <thead><tr><th><input type="checkbox" aria-label="Seleccionar todos" checked={allPicked} onChange={() => setPicked(current => { const next = new Map(current); rows.forEach(row => allPicked ? next.delete(id(row)) : next.set(id(row), row)); return next })} /></th>
          {head('date', 'Fecha')}{head('merchant', 'Comercio')}{head('category', 'Categoría')}{head('amount', 'Monto', 'num')}{head('type', 'Tipo')}{head('source', 'Fuente')}<th><span className="sr-only">Editar</span></th></tr>
          <tr className="filter-row">
            <th />
            <th />
            <th><input type="search" aria-label="Filtrar por comercio" placeholder="Filtrar" value={columns.merchant} onChange={e => setColumn('merchant')(e.target.value)} maxLength={80} /></th>
            <th><input type="search" aria-label="Filtrar por categoría" placeholder="Filtrar" value={columns.category} onChange={e => setColumn('category')(e.target.value)} maxLength={60} /></th>
            <th><div className="amount-range"><input inputMode="decimal" aria-label="Monto desde" placeholder="Desde" value={columns.min} onChange={e => setColumn('min')(e.target.value)} />
              <input inputMode="decimal" aria-label="Monto hasta" placeholder="Hasta" value={columns.max} onChange={e => setColumn('max')(e.target.value)} /></div></th>
            <th><select aria-label="Filtrar por tipo" value={columns.type} onChange={e => setColumn('type')(e.target.value)}><option value="">Todos</option>{TYPES.map(([value, label]) => <option key={value} value={value}>{label}</option>)}</select></th>
            <th /><th />
          </tr></thead>
        <tbody>{rows.map(row => <tr key={id(row)} className="clickable" onDoubleClick={() => setEditing([row])}>
          <td><input type="checkbox" aria-label={`Seleccionar ${row.merchant}`} checked={picked.has(id(row))} onChange={() => toggle(row)} /></td>
          <td>{shortDate(row.date)} {row.date.slice(0, 4)}</td>
          <td className="detail-merchant">{row.merchant}{row.corrected && <span className="pill">corregido</span>}{row.reimbursed ? <span className="pill">reintegro</span> : null}{(row.product || row.note) && <small>{[row.product, row.note].filter(Boolean).join(' · ')}</small>}</td>
          <td>{row.category}</td><td className="num">{amountText(row)}{row.reimbursed && row.gross ? <small>de {amountText({ ...row, amount: row.gross })}</small> : null}</td><td>{row.type}</td><td>{SOURCE_NAMES[row.source] ?? row.source}</td>
          <td><button className="text-link" onClick={() => setEditing([row])}>Editar</button></td></tr>)}</tbody></table></div>
      {result && rows.length === 0 && <p className="data-empty">No hay movimientos con esos filtros.</p>}
      {result && result.total > result.page && <div className="data-pager"><span>{result.offset + 1}–{result.offset + rows.length} de {result.total.toLocaleString('es-AR')}</span>
        <div><button className="outline" disabled={offset === 0} onClick={() => setOffset(Math.max(0, offset - result.page))}>Anterior</button><button className="outline" disabled={offset + result.page >= result.total} onClick={() => setOffset(offset + result.page)}>Siguiente</button></div></div>}
    </section>
    {bulk && <BulkModal seed={bulk.seed} options={options} api={api} close={() => setBulk(null)} onDone={() => setReload(n => n + 1)} />}
    {creating && <CreateModal start={creating} options={options} api={api} close={() => setCreating(null)} onChanged={() => setCatalog(n => n + 1)} />}
    {editing && <EditModal rows={editing} options={options} api={api} close={() => setEditing(null)} onSaved={(message, seed, openBulk) => { setNotice(message); setOffer(openBulk ? null : seed ?? null); if (openBulk && seed) setBulk({ seed }); setPicked(new Map()); setReload(n => n + 1) }} />}
  </div>
}
