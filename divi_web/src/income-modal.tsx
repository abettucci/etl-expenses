import { useEffect, useState, type DragEvent, type FormEvent } from 'react'
import { FileUp } from 'lucide-react'
import { INCOME_TYPES, normalizeAmount, type IncomeType } from './income'
import { Modal } from './ui'
import { argentinaDate } from './household'

type Api = (path: string, method?: string, body?: unknown) => Promise<any>
type Draft = { amount: string; date: string; type: IncomeType; description: string }
const MAX_BYTES = 3 * 1024 * 1024

function toBase64(file: File): Promise<string> {
  return new Promise((resolve, reject) => {
    const reader = new FileReader()
    reader.onload = () => resolve(String(reader.result).split(',')[1] || '')
    reader.onerror = () => reject(new Error('No pudimos leer el archivo.'))
    reader.readAsDataURL(file)
  })
}

type Expense = { source: string; key: string; date: string; merchant: string; amount: number; gross: number | null; reimbursed: number; currency: string }
const pesos = (value: number, currency = 'ARS') => currency === 'ARS'
  ? value.toLocaleString('es-AR', { style: 'currency', currency: 'ARS', maximumFractionDigits: 2 })
  : `${currency} ${value.toLocaleString('es-AR', { maximumFractionDigits: 2 })}`

// Money that came back from an expense (cash from friends, for instance): it lowers that expense and is not income.
function RefundForm({ api, close, onSaved }: { api: Api; close: () => void; onSaved: () => void }) {
  const [q, setQ] = useState('')
  const [rows, setRows] = useState<Expense[]>([])
  const [picked, setPicked] = useState<Expense | null>(null)
  const [people, setPeople] = useState('3')
  const [paid, setPaid] = useState('2')
  const [amount, setAmount] = useState('')
  const [note, setNote] = useState('')
  const [busy, setBusy] = useState(false)
  const [error, setError] = useState('')
  const gross = picked ? picked.gross ?? picked.amount + picked.reimbursed : 0

  useEffect(() => {
    if (picked) return
    let active = true
    const timer = window.setTimeout(() => {
      void api(`/v1/finance/corrections?${new URLSearchParams({ q, type: 'gasto', sort: 'date', dir: 'desc' })}`)
        .then(result => { if (active) setRows((result.rows ?? []).slice(0, 8)) })
        .catch(failure => { if (active) setError(failure instanceof Error ? failure.message : 'No pudimos buscar.') })
    }, 300)
    return () => { active = false; window.clearTimeout(timer) }
  }, [api, q, picked])

  function choose(row: Expense) {
    setPicked(row); setError('')
    const total = row.gross ?? row.amount + row.reimbursed
    setAmount(row.reimbursed ? String(row.reimbursed).replace('.', ',') : String(Math.round(total * 2 / 3 * 100) / 100).replace('.', ','))
  }
  function split(nextPeople: string, nextPaid: string) {
    setPeople(nextPeople); setPaid(nextPaid)
    const n = Number(nextPeople), k = Number(nextPaid)
    if (picked && n >= 2 && k >= 1 && k < n) setAmount(String(Math.round(gross * k / n * 100) / 100).replace('.', ','))
  }
  const value = normalizeAmount(amount)

  async function save(event: FormEvent) {
    event.preventDefault(); setError('')
    if (!picked || !value) { setError('Elegí el gasto e ingresá cuánto te devolvieron.'); return }
    if (Number(value) > gross) { setError('Lo que te devolvieron no puede superar el gasto.'); return }
    setBusy(true)
    try { await api('/v1/finance/corrections/reimbursement', 'POST', { source: picked.source, key: picked.key, amount: value, note }); onSaved(); close() }
    catch (failure) { setError(failure instanceof Error ? failure.message : 'No pudimos guardar el reintegro.'); setBusy(false) }
  }

  return <form className="stack" onSubmit={event => void save(event)}>
    {!picked ? <>
      <label>¿De qué gasto es?<input autoFocus type="search" value={q} onChange={event => setQ(event.target.value)} placeholder="Comercio, producto o importe" maxLength={80} /></label>
      <ul className="refund-list">{rows.map(row => <li key={`${row.source}|${row.key}`}><button type="button" onClick={() => choose(row)}>
        <span><b>{row.merchant}</b><small>{row.date}</small></span><strong>{pesos(row.gross ?? row.amount, row.currency)}</strong></button></li>)}
        {rows.length === 0 && <li className="data-empty">No encontramos gastos con eso.</li>}</ul>
    </> : <>
      <p className="refund-picked"><span><b>{picked.merchant}</b> · {picked.date}</span><strong>{pesos(gross, picked.currency)}</strong>
        <button type="button" className="text-link" onClick={() => { setPicked(null); setAmount('') }}>Cambiar</button></p>
      <div className="form-grid">
        <label>Pagamos entre<input inputMode="numeric" value={people} onChange={event => split(event.target.value, paid)} maxLength={2} /></label>
        <label>Te devolvieron la parte de<input inputMode="numeric" value={paid} onChange={event => split(people, event.target.value)} maxLength={2} /></label>
      </div>
      <label>Total que te devolvieron<input inputMode="decimal" value={amount} onChange={event => setAmount(event.target.value)} placeholder="0,00" maxLength={18} required /></label>
      {value && Number(value) <= gross && <p className="refund-net" role="status">{pesos(gross, picked.currency)} − {pesos(Number(value), picked.currency)} = <b>{pesos(gross - Number(value), picked.currency)}</b></p>}
      <label>Nota (opcional)<input value={note} onChange={event => setNote(event.target.value)} maxLength={200} placeholder="Ej. Me pagaron en efectivo Juan y Ana" /></label>
      <p className="alert-note">Baja el gasto de ese movimiento. No se suma como ingreso, así no se cuenta dos veces.</p>
    </>}
    {error && <p className="form-error" role="alert">{error}</p>}
    <div className="modal-actions"><button type="button" className="outline" onClick={close}>Cancelar</button><button type="submit" className="primary" disabled={busy || !picked}>{busy ? 'Guardando…' : 'Guardar reintegro'}</button></div>
  </form>
}

export function IncomeModal({ api, close, onSaved }: { api: Api; close: () => void; onSaved: () => void }) {
  const today = argentinaDate(new Date().toISOString())
  const empty: Draft = { amount: '', date: today, type: 'payment', description: '' }
  const [mode, setMode] = useState<'manual' | 'file' | 'refund'>('manual')
  const [draft, setDraft] = useState<Draft>(empty)
  const [file, setFile] = useState<{ name: string; base64: string; kind: 'payslip' | 'receipt' } | null>(null)
  const [busy, setBusy] = useState(false)
  const [error, setError] = useState('')
  const [over, setOver] = useState(false)
  const set = (patch: Partial<Draft>) => setDraft(current => ({ ...current, ...patch }))

  async function read(picked: File | undefined) {
    if (!picked || busy) return
    setError('')
    if (!picked.name.toLowerCase().endsWith('.pdf')) { setError('Por ahora solo leemos PDF. Si es una foto o captura, cargalo a mano.'); return }
    if (picked.size > MAX_BYTES) { setError('El PDF supera 3 MB.'); return }
    setBusy(true)
    try {
      const base64 = await toBase64(picked)
      const result = await api('/v1/finance/income-entries/preview', 'POST', { file_base64: base64 })
      setFile({ name: picked.name, base64, kind: result.kind })
      setDraft({ amount: result.draft.amount ? result.draft.amount.replace('.', ',') : '', date: result.draft.date || today, type: result.draft.type, description: result.draft.description || '' })
    } catch (failure) { setError(failure instanceof Error ? failure.message : 'No pudimos leer el archivo.') }
    finally { setBusy(false) }
  }

  async function save(event: FormEvent) {
    event.preventDefault(); setError('')
    const amount = normalizeAmount(draft.amount)
    if (!amount) { setError('Ingresá un importe mayor a cero, por ejemplo 150.000,50.'); return }
    setBusy(true)
    try {
      await api('/v1/finance/income-entries', 'POST', {
        amount, date: draft.date, type: draft.type, description: draft.description,
        ...(file ? { source: 'file', ...(file.kind === 'payslip' ? { payslip_base64: file.base64 } : {}) } : {}),
      })
      onSaved(); close()
    } catch (failure) { setError(failure instanceof Error ? failure.message : 'No pudimos guardar el ingreso.'); setBusy(false) }
  }

  const drop = (event: DragEvent) => { event.preventDefault(); setOver(false); void read(event.dataTransfer.files[0]) }
  const switchMode = (next: 'manual' | 'file' | 'refund') => { setMode(next); setFile(null); setDraft(empty); setError('') }
  const showForm = mode === 'manual' || (mode === 'file' && file !== null)

  return <Modal title="Registrar ingreso" subtitle="Un sueldo, un pago que te hicieron, honorarios u otro cobro." close={close}>
    <div className="segmented" role="group" aria-label="Cómo cargarlo">
      <button type="button" aria-pressed={mode === 'manual'} onClick={() => switchMode('manual')}>A mano</button>
      <button type="button" aria-pressed={mode === 'file'} onClick={() => switchMode('file')}>Desde un archivo</button>
      <button type="button" aria-pressed={mode === 'refund'} onClick={() => switchMode('refund')}>Reintegro</button>
    </div>
    {mode === 'refund' && <RefundForm api={api} close={close} onSaved={onSaved} />}
    {mode === 'file' && !file && <label className={`dropzone ${over ? 'over' : ''}`} onDragOver={event => { event.preventDefault(); setOver(true) }} onDragLeave={() => setOver(false)} onDrop={drop}>
      <FileUp size={22} aria-hidden="true" />
      <span>{busy ? 'Leyendo el archivo…' : 'Arrastrá un PDF o tocá para elegirlo'}</span>
      <small>Recibo de sueldo o comprobante de pago, hasta 3 MB</small>
      <input type="file" accept="application/pdf,.pdf" disabled={busy} onChange={event => { void read(event.target.files?.[0]); event.target.value = '' }} />
    </label>}
    {file && <p className={file.kind === 'payslip' ? 'alert-message' : 'alert-warn'} role="status">
      {file.kind === 'payslip' ? `Leímos el recibo de sueldo (${file.name}). Revisá los datos antes de guardar.` : `No es un recibo de sueldo conocido (${file.name}). Completamos lo que pudimos: revisá el importe y la fecha.`}
      {' '}<button type="button" className="text-link" onClick={() => switchMode('file')}>Cambiar archivo</button>
    </p>}
    {showForm && <form className="stack" onSubmit={event => void save(event)}>
      <label>Importe en pesos<input autoFocus inputMode="decimal" placeholder="0,00" value={draft.amount} onChange={event => set({ amount: event.target.value })} required maxLength={18} /></label>
      <div className="form-grid">
        <label>Fecha de cobro<input type="date" max={today} value={draft.date} onChange={event => set({ date: event.target.value })} required /></label>
        <label>Tipo<select value={draft.type} onChange={event => set({ type: event.target.value as IncomeType })}>{INCOME_TYPES.map(item => <option key={item.value} value={item.value}>{item.label}</option>)}</select></label>
      </div>
      <label>Descripción (opcional)<input value={draft.description} onChange={event => set({ description: event.target.value })} maxLength={80} placeholder="Ej. Pago del proyecto de noviembre" /></label>
      {error && <p className="form-error" role="alert">{error}</p>}
      <div className="modal-actions"><button type="button" className="outline" onClick={close}>Cancelar</button><button type="submit" className="primary" disabled={busy}>{busy ? 'Guardando…' : 'Guardar ingreso'}</button></div>
    </form>}
    {!showForm && error && <p className="form-error" role="alert">{error}</p>}
  </Modal>
}
