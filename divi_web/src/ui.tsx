import { useEffect, useRef, type ReactNode } from 'react'

export const money = new Intl.NumberFormat('es-AR', { style: 'currency', currency: 'ARS', maximumFractionDigits: 0 })
export const cash = (value: number | null | undefined) => value === null || value === undefined ? '—' : money.format(value)
export const monthName = (month: string) => {
  const text = new Date(`${month}-01T12:00:00`).toLocaleDateString('es-AR', { month: 'long', year: 'numeric' }).replace(' de ', ' ')
  return text.charAt(0).toUpperCase() + text.slice(1)
}
export const shortDate = (date: string) => new Date(`${date.slice(0, 10)}T12:00:00`).toLocaleDateString('es-AR', { day: 'numeric', month: 'short' }).replace('.', '')

export function Modal({ title, subtitle, close, children, wide = false }: { title: string; subtitle?: string; close: () => void; children: ReactNode; wide?: boolean }) {
  const box = useRef<HTMLElement>(null)
  const backdrop = useRef<HTMLDivElement>(null)
  const onClose = useRef(close)
  onClose.current = close
  useEffect(() => {
    const previous = document.activeElement as HTMLElement | null
    if (!box.current?.contains(document.activeElement)) box.current?.focus()
    // With one dialog on top of another, Escape only closes the one on top.
    const key = (event: KeyboardEvent) => {
      const open = document.querySelectorAll('.modal-backdrop')
      if (event.key === 'Escape' && open[open.length - 1] === backdrop.current) onClose.current()
    }
    window.addEventListener('keydown', key)
    document.body.style.overflow = 'hidden'
    return () => {
      window.removeEventListener('keydown', key)
      if (!document.querySelector('.modal-backdrop')) document.body.style.overflow = ''
      previous?.focus?.()
    }
  }, [])
  return <div ref={backdrop} className="modal-backdrop" role="presentation" onMouseDown={event => { if (event.target === event.currentTarget) close() }}>
    <section ref={box} tabIndex={-1} className={`modal ${wide ? 'wide' : ''}`} role="dialog" aria-modal="true" aria-label={title}>
      <button className="close" onClick={close} aria-label="Cerrar">×</button>
      <header><h2>{title}</h2>{subtitle && <p>{subtitle}</p>}</header>
      {children}
    </section>
  </div>
}

export function PageHead({ title, description, children }: { title: string; description?: ReactNode; children?: ReactNode }) {
  return <header className="page-head"><div><h1>{title}</h1>{description && <p>{description}</p>}</div>{children && <div className="page-actions">{children}</div>}</header>
}
