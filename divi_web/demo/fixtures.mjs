// Invented sample data for the local design preview. Nothing here comes from a real account.
const MONTHS = ['2026-06', '2026-07', '2026-08', '2026-09', '2026-10', '2026-11', '2026-12']
const EXPENSES = [982000, 1054000, 1121000, 1089000, 1196000, 1248000, 214000]
const INCOME = [1850000, 2420000, 1920000, 1960000, 2010000, 2085000, null]

const balance = {
  mode: 'live', currency: 'ARS', as_of: '2026-12-05',
  bank_income: { included: true, available: true },
  months: MONTHS.map((month, i) => {
    const registered = INCOME[i], expenses = EXPENSES[i]
    const mp = registered === null ? 0 : [213000, 480000, 0, 1617000, 95000, 330000][i % 6]
    const income = registered === null ? null : registered + mp
    const savings = income === null ? null : income - expenses
    return { month, income, expenses, savings, savings_rate: income ? Math.round(savings / income * 1000) / 10 : null, partial: month === '2026-12',
      income_registered: registered, income_banks: mp ? { mercado_pago: mp } : {} }
  }),
}

const CATEGORIES = [['Supermercado', 412000, 371000], ['Hogar y servicios', 268000, 255000], ['Comida y salidas', 196000, 142000],
  ['Transporte', 121000, 133000], ['Salud', 98000, 76000], ['Suscripciones', 64000, 61000], ['Ropa', 55000, 92000], ['Otros', 34000, 41000]]
const total = CATEGORIES.reduce((a, c) => a + c[1], 0)
const movement = (name, current, previous) => ({ name, current, previous, change_abs: current - previous,
  change_pct: previous ? Math.round((current - previous) / previous * 1000) / 10 : null, share: current / total,
  baseline: Math.round(previous * 0.97), vs_baseline_pct: previous ? Math.round((current / (previous * 0.97) - 1) * 1000) / 10 : null })
const fx = { usd_converted_ars: 86400, quotes_used: { first: '2026-06-01', last: '2026-12-04' }, skipped_currencies: 0, source: { name: 'Argentina Datos', house: 'oficial', field: 'venta' } }

const insights = {
  fx, currency: 'ARS', as_of: '2026-12-05', has_history: true,
  months: MONTHS.map((month, i) => ({ month, total: EXPENSES[i], partial: month === '2026-12' })),
  current_month: { month: '2026-12', spent: 214000, days_elapsed: 5, days_in_month: 31, projected: 1327000, vs_latest_closed_pct: 6.3 },
  latest: { month: '2026-11', total: 1248000, previous_month: '2026-10', previous_total: 1196000, change_abs: 52000, change_pct: 4.3, baseline_total: 1135000, vs_baseline_pct: 10 },
  categories: CATEGORIES.map(c => movement(...c)),
  merchants_up: [movement('Coto', 188000, 141000), movement('Rappi', 96000, 58000), movement('Farmacity', 71000, 44000)],
  merchants_down: [movement('Zara', 21000, 78000), movement('YPF', 84000, 101000)],
  new_merchants: [movement('Easy', 63000, 0)],
  category_trend: Object.fromEntries(CATEGORIES.slice(0, 5).map(([n, c]) => [n, [0.78, 0.84, 0.9, 0.86, 0.95, 1].map(f => Math.round(c * f))])),
  insights: [
    { kind: 'total', severity: 'up', change_abs: 52000, change_pct: 4.3 },
    { kind: 'category_spike', severity: 'up', name: 'Comida y salidas', current: 196000, baseline: 139000, change_pct: 41 },
    { kind: 'new_merchant', severity: 'info', name: 'Easy', current: 63000 },
    { kind: 'pace', severity: 'info', projected: 1327000, change_pct: 6.3 },
  ],
}

const compareItem = (name, current, avg3) => ({ name, current, avg_3m: avg3, avg_6m: Math.round(avg3 * 0.94),
  vs_avg_3m_abs: current - avg3, vs_avg_3m_pct: Math.round((current / avg3 - 1) * 1000) / 10,
  vs_avg_6m_abs: current - Math.round(avg3 * 0.94), vs_avg_6m_pct: Math.round((current / (avg3 * 0.94) - 1) * 1000) / 10,
  share_current: Math.round(current / 214000 * 1000) / 10, share_avg_3m: Math.round(avg3 / 1177000 * 1000) / 10,
  share_avg_6m: Math.round(avg3 / 1177000 * 960) / 10, share_vs_avg_3m_pp: Math.round((current / 214000 - avg3 / 1177000) * 1000) / 10 })
const comparisons = {
  fx,
  comparisons: { as_of: '2026-12-05', partial_month: '2026-12', days_elapsed: 5, days_in_month: 31, projected_total: 1327000,
    windows: { current: '2026-12', avg_3m: ['2026-09', '2026-10', '2026-11'], avg_6m: MONTHS.slice(0, 6) },
    categories: { items: [compareItem('Supermercado', 74000, 385000), compareItem('Hogar y servicios', 62000, 258000), compareItem('Comida y salidas', 38000, 158000), compareItem('Transporte', 19000, 128000), compareItem('Salud', 12000, 84000)], totals: { current: 214000, avg_3m: 1177000, avg_6m: 1106000 } },
    merchants: { items: [compareItem('Coto', 41000, 152000), compareItem('Edenor', 33000, 61000), compareItem('Rappi', 21000, 71000), compareItem('YPF', 14000, 92000)], totals: { current: 214000, avg_3m: 1177000, avg_6m: 1106000 } } },
  evolution: { window_total: EXPENSES.reduce((a, b) => a + b, 0), months: MONTHS.map((month, i) => ({ month, partial: month === '2026-12', total: EXPENSES[i], share_of_window: 14,
    top_categories: [{ name: 'Supermercado', amount: 0, share: 33 }, { name: 'Hogar y servicios', amount: 0, share: 21 + i % 3 }, { name: 'Comida y salidas', amount: 0, share: 13 + i % 4 }, { name: 'Transporte', amount: 0, share: 10 }], top_merchants: [] })) },
  payment_methods: { window_total: 6900000, methods: [{ name: 'Tarjeta de crédito', amount: 3519000, share: 51 }, { name: 'Débito', amount: 1587000, share: 23 }, { name: 'Mercado Pago', amount: 1242000, share: 18 }, { name: 'Efectivo', amount: 552000, share: 8 }] },
}

const forecast = {
  mode: 'live', currency: 'ARS', as_of: '2026-12-05',
  period: { history_start: '2026-06-01', history_end: '2026-11-30', forecast_month: '2026-12-01', months_observed: 6 },
  forecast: { monthly_total: 1163000, recurring_total: 486000, flexible_total: 677000, current_month_spent: 214000, projected_month_end: 1327000, trend_vs_last_month: 0.063, confidence: 'media' },
  monthly_history: MONTHS.slice(0, 6).map((m, i) => ({ month: `${m}-01`, amount: EXPENSES[i] })),
  categories: CATEGORIES.slice(0, 5).map(([category, amount]) => ({ category, expected_monthly: amount, share: amount / total })),
  recurring: [['Edenor', 'Hogar y servicios', 61000], ['Fibertel', 'Hogar y servicios', 38000], ['Netflix', 'Suscripciones', 14500], ['Spotify', 'Suscripciones', 5200], ['Sportclub', 'Salud', 46000]]
    .map(([merchant, category, v]) => ({ merchant, category, expected_monthly: v, typical_charge: v, months_observed: 6, observation_rate: 1 })),
}

const sources = {
  total_rows: 4821, dataset: 'PRD', view: 'gastos_totales',
  sources: [['bank_payments', 'Tarjetas y débitos', 1980, 38200000], ['mp_data', 'Mercado Pago', 1412, 14900000], ['bank_transfers', 'Transferencias bancarias', 622, 22100000], ['carrefour_data', 'Carrefour', 807, 3400000]]
    .map(([source, label, rows, amount], i) => ({ source, label, rows, totals: [{ currency: 'ARS', amount, rows }, ...(i === 0 ? [{ currency: 'USD', amount: 842.5, rows: 31 }] : [])],
      current: [{ currency: 'ARS', rows: 24 - i * 4, amount: 98000 - i * 17000 }], ars_equivalent: i === 0 ? amount + 1230000 : amount, first_date: '2024-03-02', last_date: '2026-12-04', last_ingested_at: '2026-12-04T21:14:00', invalid_dates: i === 1 ? 7 : 0, flags: i === 1 ? [{ kind: 'invalid_dates', count: 7 }] : [] })),
  categories: CATEGORIES.map(([name], i) => ({ name, rows: 900 - i * 90 })),
}

const txColumns = ['fecha', 'comercio', 'categoria', 'producto', 'tipo_movimiento', 'monto_total', 'divisa', 'monto_en_pesos', 'extraido_de', 'metodo_pago']
const txRows = Array.from({ length: 50 }, (_, i) => {
  const [comercio, categoria] = [['Coto', 'Supermercado'], ['Edenor', 'Hogar y servicios'], ['Rappi', 'Comida y salidas'], ['YPF', 'Transporte'], ['Farmacity', 'Salud'], ['Netflix', 'Suscripciones']][i % 6]
  return { fecha: `2026-1${i < 20 ? 2 : 1}-${String(i < 20 ? 5 - Math.floor(i / 4) : 30 - (i - 20)).padStart(2, '0')}T${String(9 + i % 12).padStart(2, '0')}:20:00`, comercio, categoria, producto: i % 3 ? '' : 'Compra', tipo_movimiento: i % 7 === 3 ? 'ingreso' : 'gasto', monto_total: (i % 7 === 3 ? -1 : 1) * (4200 + (i * 7919) % 61000), divisa: 'ARS', extraido_de: i % 2 ? 'mp_data' : 'bank_payments', metodo_pago: i % 2 ? 'Mercado Pago' : 'Crédito' }
})

txRows.forEach((row, i) => { if (i % 9 === 4) { row.divisa = 'USD'; row.monto_total = Math.sign(row.monto_total) * (12 + i) } row.monto_en_pesos = row.divisa === 'USD' ? row.monto_total * 1450 : row.monto_total })

const catalog = {
  project: 'proyecto-demo', dataset: 'PRD',
  objects: ['gastos_totales', 'bank_payments', 'mp_data', 'carrefour_data'].map((name, i) => ({ name, type: i ? 'TABLE' : 'VIEW', description: ['Vista unificada de todos los gastos.', 'Compras con tarjeta y débitos.', 'Pagos de Mercado Pago.', 'Tickets de Carrefour.'][i], rows: i ? 1980 - i * 300 : null, size_bytes: i ? 2_400_000 / i : null, modified: '2026-12-04T21:14:00',
    columns: [{ name: 'fecha', type: 'DATE', description: 'Fecha del movimiento.' }, { name: 'comercio', type: 'STRING', description: 'Comercio depurado.' }, { name: 'monto_total', type: 'FLOAT', description: 'Importe en la divisa original.' }] })),
}

const slip = (period, label, gross, net) => ({ period, period_label: label, pay_date: `${period}-28`, employer: 'Empresa Demo SA', position: 'Analista', level: 'SSr', bank: 'Banco Demo',
  identifiers: { cuil: '••••1234', legajo: '••••0042', account: '••••9876' },
  haberes: [{ concept: 'Sueldo básico', amount: gross * 0.86 }, { concept: 'Adicional', amount: gross * 0.14 }],
  descuentos: [{ concept: 'Jubilación', amount: (gross - net) * 0.6 }, { concept: 'Obra social', amount: (gross - net) * 0.4 }],
  gross, deductions: gross - net, net, deductions_pct_of_gross: 17 })
const slips = [slip('2026-11', 'Noviembre 2026', 2510000, 2085000), slip('2026-10', 'Octubre 2026', 2420000, 2010000), slip('2026-09', 'Septiembre 2026', 2360000, 1960000)]
const payslips = { currency: 'ARS', payslips: slips, summary: { count: 3, months: [...slips].reverse().map(({ period, period_label, gross, deductions, net, deductions_pct_of_gross }) => ({ period, period_label, gross, deductions, net, deductions_pct_of_gross })),
  averages: { gross: 2430000, deductions: 411667, net: 2018333, deductions_pct_of_gross: 17 }, deductions_by_concept: [{ concept: 'Jubilación', average: 247000, pct_of_gross: 10.2 }, { concept: 'Obra social', average: 164667, pct_of_gross: 6.8 }] } }

const positions = [['Cedears', 'AAPL', 'Cedear Apple', 13, 21180], ['Cedears', 'KO', 'Cedear Coca-Cola', 22, 24100], ['Bonos', 'AL30', 'Bono AL30', 532, 808], ['Acciones', 'GGAL', 'Grupo Galicia', 60, 7450], ['Fondos', 'BCMMA', 'Money Market', 23256, 12.91]]
  .map(([section, ticker, description, quantity, price]) => ({ section, ticker, description, quantity, price, value: Math.round(quantity * price) }))
const sectionTotals = positions.reduce((a, p) => ({ ...a, [p.section]: (a[p.section] || 0) + p.value }), {})
const holdingsTotal = positions.reduce((a, p) => a + p.value, 0)
const investments = {
  holdings: { as_of: '2026-11-30', positions, section_totals: sectionTotals, holdings_total: holdingsTotal, printed_total: holdingsTotal + 250000, cash_and_dollars_note: 'El total incluye saldos en pesos y dólares que el resumen no convierte.' },
  holdings_history: [{ as_of: '2026-11-30', holdings_total: holdingsTotal }, { as_of: '2026-10-31', holdings_total: Math.round(holdingsTotal * 0.93) }],
  income_by_month: [{ month: '2026-10', currency: 'Pesos', amount: 18400 }, { month: '2026-11', currency: 'Pesos', amount: 31229 }],
  movements: [{ date: '2026-11-11', ticker: 'AL30', description: 'Renta y amortización', kind: 'amortization', currency: 'Pesos', amount: 31229 }],
  trades: [{ trade_date: '2026-09-22', ticker: 'AAPL', side: 'COMPRA', quantity: 13, price: 21000, gross: 273000, fee: 900, net: -273900 }],
}

const groups = [{ group_id: 'g1', name: 'Casa', currency: 'ARS', role: 'owner', kind: 'household' }, { group_id: 'g2', name: 'Viaje a Bariloche', currency: 'ARS', role: 'member', kind: 'general' }, { group_id: 'g3', name: 'Asado de los jueves', currency: 'ARS', role: 'owner', kind: 'general' }]
const members = [['u1', 'Vos', 'owner'], ['u2', 'Sofi', 'member'], ['u3', 'Nico', 'member']].map(([user_id, display_name, role]) => ({ user_id, display_name, role, active: true, claim_state: 'claimed' }))
const groupExpenses = [['Expensas', 186000, 'u1', '2026-12-03', 'Hogar'], ['Supermercado', 94200, 'u2', '2026-12-02', 'Comida'], ['Internet', 38000, 'u3', '2026-12-01', 'Servicios'], ['Verdulería', 17800, 'u2', '2026-11-27', 'Comida']]
  .map(([description, amount, payer, date, category], i) => ({ expense_id: `e${i}`, description, amount: String(amount), currency: 'ARS', category, created_at: `${date}T12:00:00Z`, expense_date: date, payers: [{ user_id: payer, amount: String(amount) }], shares: { u1: String(amount / 3), u2: String(amount / 3), u3: String(amount / 3) } }))
const settlements = { balances: { u1: '74000', u2: '-1800', u3: '-72200' }, settlements: [{ from_user_id: 'u3', to_user_id: 'u1', amount: '72200' }, { from_user_id: 'u2', to_user_id: 'u1', amount: '1800' }] }

const profile = { profile: { display_name: 'Persona Demo', email: 'demo@example.com' }, finance_linked: true,
  sources: [{ id: 'etl', name: 'Historial ETL', status: 'linked', detail: 'Gastos procesados desde tus fuentes administradas.' }, { id: 'gmail', name: 'Gmail', status: 'setup', detail: '' }, { id: 'mercadopago', name: 'Mercado Pago', status: 'setup', detail: 'Pagos y cobros de tu cuenta.' }, { id: 'binance', name: 'Binance', status: 'setup', detail: '' }, { id: 'balanz', name: 'Balanz', status: 'not_available', detail: 'Importá tus archivos desde Datos → Inversiones.' }, { id: 'telegram', name: 'Telegram', status: 'setup', detail: 'Cargá gastos por foto, voz o texto.' }],
  telegram: { finance_url: 'https://t.me/demo_finance_bot', groups_url: 'https://t.me/demo_groups_bot', personal_access: true, detail: 'Dos bots: uno para tus finanzas y otro para grupos.' } }

const flows = [{ value: 'bank_payments', label: 'Tarjetas y débitos' }, { value: 'mp_data', label: 'Mercado Pago' }]
const options = { mappings: [], merchants: ['Coto', 'Rappi', 'YPF'], categories: CATEGORIES.map(c => c[0]), subcategories: { Supermercado: ['Almacén', 'Limpieza'] }, flows, places_enabled: true }
const candidates = [['OPESSA NORDELTA', 'YPF', 'Transporte', 91, 14], ['MERPAGO*KIOSCO24', 'Kiosco 24', 'Comida y salidas', 72, 9], ['DLO*RAPPI', 'Rappi', 'Comida y salidas', 96, 7], ['COMPRA 00123 SA', '', '', null, 4]]
  .map(([raw, m, c, conf, n], i) => ({ candidate_id: `c${i}`, flow: i % 2 ? 'mp_data' : 'bank_payments', comercio_raw: raw, suggested_comercio_depurado: m || undefined, suggested_categoria: c || undefined, confidence: conf, appearance_count: n }))

const incomes = { currency: 'ARS', monthly_totals: [], entries: [
  { id: 'payslip-2026-11', month: '2026-11', date: '2026-11-28', amount: 2085000, type: 'salary', description: 'Sueldo Noviembre 2026', source: 'payslip' },
  { id: 'a1', month: '2026-11', date: '2026-11-14', amount: 150000, type: 'payment', description: 'Devolución del viaje', source: 'manual' },
  { id: 'a2', month: '2026-10', date: '2026-10-30', amount: 2010000, type: 'salary', description: 'Sueldo Octubre 2026', source: 'payslip' } ] }

const custom = { categories: [], merchants: [] }

export function handle(path, method, query, body) {
  const route = `${method} ${path}`
  if (path === '/v1/finance/income/analysis') {
    const steps = [{ from: '2026-09', to: '2026-10', months: 1, gross_change_pct: 2.5, net_change_pct: 2.5, inflation_pct: 2.7, real_change_pct: -0.2, beat_inflation: false, raise: true }, { from: '2026-10', to: '2026-11', months: 1, gross_change_pct: 3.7, net_change_pct: 3.7, inflation_pct: 2.4, real_change_pct: 1.3, beat_inflation: true, raise: true }]
    const summary = { first_period: '2026-09', last_period: '2026-11', gross_growth_pct: 6.4, inflation_pct: 5.2, real_growth_pct: 1.1, raises_count: 2, largest_raise: steps[1], raise_months: ['2026-10', '2026-11'], months_beating_inflation: 1, months_compared: 2 }
    // Six months without a raise, to show the inflation piled up between two of them.
    const demo = [[1, 25, 13.2], [2, 0, 11], [3, 0, 8.8], [4, 0, 4.2], [5, 0, 4.6], [6, 15, 4]].map(([m, gross, inf]) => ({ from: `2026-0${m}`, to: `2026-0${m + 1}`, months: 1, gross_change_pct: gross, net_change_pct: gross, inflation_pct: inf, real_change_pct: Math.round(((1 + gross / 100) / (1 + inf / 100) - 1) * 1000) / 10, beat_inflation: gross > inf, raise: gross > 0, ...(m === 6 ? { previous_raise: '2026-02', inflation_since_raise_pct: 36.9, real_since_raise_pct: -16 } : {}) }))
    return { count: 7, steps: demo, raises: steps, largest_raise: steps[1], all_time: summary, year: { ...summary, year: 2026 } }
  }
  if (route === 'POST /v1/finance/income-entries/preview') return { kind: 'payslip', draft: { date: '2026-11-28', amount: '2085000.00', type: 'salary', description: 'Sueldo Noviembre 2026' } }
  if (route === 'POST /v1/finance/income-entries') { incomes.entries.unshift({ id: `n${incomes.entries.length}`, month: '2026-12', date: '2026-12-05', amount: 100000, type: 'payment', description: 'Ingreso de prueba', source: 'manual' }); return incomes }
  if (path.startsWith('/v1/finance/income-entries')) return incomes
  if (route === 'GET /v1/finance/balance') {
    if (query?.get('bank_income') !== '0') return balance
    return { ...balance, bank_income: { included: false, available: true }, months: balance.months.map(m => {
      const savings = m.income_registered === null ? null : m.income_registered - m.expenses
      return { ...m, income: m.income_registered, savings, savings_rate: m.income_registered ? Math.round(savings / m.income_registered * 1000) / 10 : null, income_banks: {} } }) }
  }
  if (route === 'GET /v1/finance/insights') {
    const from = query?.get('from') || insights.latest.month, to = query?.get('to') || insights.latest.month
    const count = (Number(to.slice(0, 4)) - Number(from.slice(0, 4))) * 12 + Number(to.slice(5)) - Number(from.slice(5)) + 1
    return { ...insights, latest: { ...insights.latest, from, month: to, months: count, total: insights.latest.total * count } }
  }
  if (route === 'GET /v1/finance/comparisons') return comparisons
  if (route === 'GET /v1/finance/corrections') {
    const q = (query?.get('q') || '').toLowerCase(), missing = query?.get('missing')
    const all = txRows.slice(0, 40).map((r, i) => ({ source: r.extraido_de, key: `k${i}`, date: r.fecha.slice(0, 10), merchant: i % 5 === 2 ? 'Sin comercio' : i === 6 ? 'Cabify2648Vg27AKkJ' : r.comercio, raw_merchant: i % 5 === 2 ? '' : i === 6 ? 'Cabify2648Vg27AKkJ' : r.comercio.toUpperCase(), category: i % 4 === 1 ? 'Sin categorizar' : r.categoria, product: r.producto, note: '', amount: r.monto_total, currency: r.divisa, type: r.tipo_movimiento, corrected: i === 3, gross: i === 0 ? 693000 : r.monto_total, reimbursed: i === 0 ? 462000 : 0 }))
    const has = (value, part) => !part || value.toLowerCase().includes(part.toLowerCase())
    const min = parseFloat(query?.get('min_amount')), max = parseFloat(query?.get('max_amount'))
    const starts = (query?.get('starts') || '').toUpperCase().replace(/[^A-Z0-9]+/g, '')
    const rows = all.filter(r => (!starts || (r.raw_merchant || r.merchant).toUpperCase().replace(/[^A-Z0-9]+/g, '').startsWith(starts)) && (!q || `${r.merchant} ${r.category}`.toLowerCase().includes(q)) && (missing !== 'categoria' || r.category === 'Sin categorizar') && (missing !== 'comercio' || r.merchant === 'Sin comercio') && (missing !== 'any' || r.category === 'Sin categorizar' || r.merchant === 'Sin comercio')
      && (!query?.get('type') || r.type === query.get('type')) && has(r.merchant, query?.get('merchant')) && has(r.category, query?.get('category'))
      && !(Math.abs(r.amount) < min) && !(Math.abs(r.amount) > max))
    const by = { date: r => r.date, merchant: r => r.merchant.toLowerCase(), category: r => r.category.toLowerCase(), amount: r => Math.abs(r.amount), type: r => r.type, source: r => r.source }[query?.get('sort') || 'date']
    rows.sort((a, b) => (by(a) > by(b) ? 1 : by(a) < by(b) ? -1 : 0) * (query?.get('dir') === 'asc' ? 1 : -1))
    return { rows, total: rows.length, offset: 0, page: 100 }
  }
  if (route === 'POST /v1/finance/corrections/reimbursement') return { gross: 693000, reimbursed: Number(body?.amount) || 0, net: 693000 - (Number(body?.amount) || 0), currency: 'ARS' }
  if (route.startsWith('POST /v1/finance/corrections')) return { updated: 1 }
  if (route === 'GET /v1/finance/expenses/detail') {
    const month = query?.get('to') || '2026-11'
    const rows = CATEGORIES.flatMap(([category, amount], i) => [0.55, 0.3, 0.15].map((part, j) => ({ date: `${month}-${String(26 - i - j * 3).padStart(2, '0')}`, merchant: ['Coto', 'Edenor', 'Rappi', 'YPF', 'Farmacity', 'Netflix', 'Zara', 'Kiosco'][i], category, currency: 'ARS', amount: Math.round(amount * part), amount_ars: Math.round(amount * part), source_label: ['Tarjeta de crédito Santander', 'Mercado Pago · dinero en cuenta', 'Transferencias Santander'][j], note: '' })))
    const total = rows.reduce((a, r) => a + r.amount_ars, 0)
    const sources = [...new Set(rows.map(r => r.source_label))].map(label => { const mine = rows.filter(r => r.source_label === label); const amount = mine.reduce((a, r) => a + r.amount_ars, 0); return { label, amount_ars: amount, count: mine.length, share: amount / total } }).sort((a, b) => b.amount_ars - a.amount_ars)
    return { from: query?.get('from') || month, to: month, rows, sources, total_ars: total, truncated: false }
  }
  if (route === 'GET /v1/finance/forecast') return forecast
  if (route === 'GET /v1/finance/data/sources') return sources
  if (route === 'GET /v1/finance/data/files') return { batches: { summary: { n: 128, first_at: '2024-03-02T10:00:00', last_at: '2026-12-04T21:14:00' }, items: [{ ref: 'lote-0128', ingested_at: '2026-12-04 21:14' }] }, receipts: [{ ref: 't-91', detail: 'Carrefour', amount: 48200, method: 'Débito', ingested_at: '2026-12-02 18:03' }], gmail: [{ ref: 'm-44', detail: 'Aviso de compra', amount: 12900, ingested_at: '2026-12-04 09:11' }], errors: [] }
  if (route === 'GET /v1/finance/data/catalog') return catalog
  if (route === 'GET /v1/finance/data/preview') return { name: 'gastos_totales', type: 'VIEW', rows_total: 4821, limit: 50, offset: 0, columns: txColumns.map(name => ({ name, type: 'STRING' })), rows: txRows.slice(0, 10) }
  if (route === 'GET /v1/finance/data/transactions') return { columns: txColumns, rows: txRows, total: 4821, limit: 50, offset: 0 }
  if (path.startsWith('/v1/finance/payslips')) {
    const rates = base => Object.fromEntries(slips.map(({ period }, i) => [period, { rate: base + i * 20, date: `${period}-28` }]))
    return { ...payslips, fx: { oficial: rates(1500), blue: rates(1540), ccl: rates(1620) } }
  }
  if (path.startsWith('/v1/finance/investments')) return investments
  if (route === 'GET /v1/groups') return groups
  if (/^\/v1\/groups\/[^/]+\/members$/.test(path)) return members
  if (/^\/v1\/groups\/[^/]+\/expenses$/.test(path)) return groupExpenses
  if (/^\/v1\/groups\/[^/]+\/settlements$/.test(path)) return settlements
  if (route === 'GET /v1/me') return { user_id: 'u1' }
  if (route === 'GET /v1/profile/overview') return profile
  if (route === 'GET /v1/integrations/status') return { gmail: { connected: false, has_more: false }, binance: { connected: false } }
  if (path === '/v1/alerts/settings') return { thresholds: { percent_threshold: 15, absolute_threshold: 1000, source: 'stored' }, updated_at: '2026-11-20T10:00:00', updated_by: null, channels: { telegram: true, whatsapp: false }, whatsapp_sender_available: false }
  if (path === '/v1/finance/merchant-mapping/options') return { ...options, categories: [...new Set([...options.categories, ...custom.categories])], merchants: [...new Set([...options.merchants, ...custom.merchants])], custom }
  if (path.startsWith('/v1/finance/catalog')) {
    const key = body?.kind === 'merchant' ? 'merchants' : 'categories'
    custom[key] = path.endsWith('/delete') ? custom[key].filter(v => v !== body?.name) : [...custom[key], body?.name]
    return { custom }
  }
  if (path === '/v1/finance/merchant-mapping/candidates') return candidates
  if (path === '/v1/finance/merchant-mapping/save') return { ok: true }
  if (path === '/v1/finance/assistant') return { answer: 'En noviembre gastaste $ 1.248.000. Lo que más pesó fue Supermercado (33%).' }
  return undefined
}
