// Merchants that put a different transaction id in every name ("CABIFY AR 2618VG0MYDVS",
// "Cabify2648Vg27AKkJ"). The fixed part at the start is what a rule should match.

// Matches how the loader reads names: no accents, upper case, letters and digits only.
export const normalizeName = (value: string) =>
  value.normalize('NFKD').replace(/[\u0300-\u036f]/g, '').toUpperCase().replace(/[^A-Z0-9]+/g, '')

export function guessPrefix(raw: string): string {
  const text = raw.trim()
  const parts = text.split(/\s+/)
  // Several words: drop the trailing words that carry digits (the id).
  while (parts.length > 1 && /\d/.test(parts[parts.length - 1])) parts.pop()
  let guess = parts.join(' ')
  // One glued word ("Cabify2648Vg27AKkJ"): keep what comes before the first digit.
  const digit = guess.search(/\d/)
  if (digit > 0) guess = guess.slice(0, digit)
  guess = guess.replace(/[^A-Za-z0-9\u00c0-\u024f]+$/, '')
  return guess.length >= 3 ? guess : text
}

// True when the name carries an id, so an exact rule on it would never match again.
export const hasVariableId = (raw: string) => guessPrefix(raw) !== raw.trim()
