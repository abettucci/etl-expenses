// Months are 'YYYY-MM' strings, so they sort and compare as text.
export type Period = { from: string; to: string }

export function shiftMonth(month: string, delta: number): string {
  const index = Number(month.slice(0, 4)) * 12 + Number(month.slice(5, 7)) - 1 + delta
  return `${Math.floor(index / 12)}-${String(index % 12 + 1).padStart(2, '0')}`
}

export function currentMonth(now = new Date()): string {
  return new Intl.DateTimeFormat('sv-SE', { timeZone: 'America/Argentina/Buenos_Aires', year: 'numeric', month: '2-digit' }).format(now).slice(0, 7)
}

export function monthTitle(month: string): string {
  const text = new Date(`${month}-01T12:00:00`).toLocaleDateString('es-AR', { month: 'long', year: 'numeric' }).replace(' de ', ' ')
  return text.charAt(0).toUpperCase() + text.slice(1)
}

export function periodTitle({ from, to }: Period): string {
  return from === to ? monthTitle(to) : `${monthTitle(from)} a ${monthTitle(to).toLowerCase()}`
}

// Keeps a range ordered and no longer than the 24 months the API accepts.
export function clampPeriod({ from, to }: Period, changed: 'from' | 'to'): Period {
  if (from > to) return changed === 'from' ? { from, to: from } : { from: to, to }
  if (shiftMonth(to, -23) > from) return changed === 'from' ? { from, to: shiftMonth(from, 23) } : { from: shiftMonth(to, -23), to }
  return { from, to }
}
