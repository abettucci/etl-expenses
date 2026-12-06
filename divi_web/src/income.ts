export type IncomeType = 'salary' | 'payment' | 'freelance' | 'other'
export type IncomeEntry = { id: string; month: string; date: string; amount: number; type: IncomeType; description: string; source: string }
export type IncomeList = { entries: IncomeEntry[]; monthly_totals: { month: string; amount: number }[] }
export const INCOME_TYPES: { value: IncomeType; label: string }[] = [
  { value: 'salary', label: 'Sueldo' }, { value: 'payment', label: 'Pago recibido' },
  { value: 'freelance', label: 'Honorarios' }, { value: 'other', label: 'Otro' },
]
export const incomeTypeLabel = (type: string) => INCOME_TYPES.find(item => item.value === type)?.label ?? 'Otro'

// Accepts 1.234.567,50 · 1234567,5 · 1234567.50 and returns the API format, or null.
export function normalizeAmount(text: string): string | null {
  const raw = text.trim().replace(/[$\s]/g, '')
  const plain = raw.includes(',') ? raw.replace(/\./g, '').replace(',', '.') : /^\d{1,3}(\.\d{3})+$/.test(raw) ? raw.replace(/\./g, '') : raw
  if (!/^\d{1,12}(\.\d{1,2})?$/.test(plain) || Number(plain) <= 0) return null
  return Number(plain).toFixed(2)
}

export function isIncomeList(value: unknown): value is IncomeList {
  const list = value as IncomeList
  return Boolean(list) && Array.isArray(list.entries) && Array.isArray(list.monthly_totals)
}
