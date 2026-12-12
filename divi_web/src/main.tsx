import { useEffect, useMemo, useState, type FormEvent, type ReactNode } from 'react'
import { createRoot } from 'react-dom/client'
import './app.css'
import { TicketSplitter } from './ticket_splitter/TicketSplitter'
import { ProductNavigation } from './product-navigation'
import { FinancialBalance } from './financial-balance'
import { FinancialInsights } from './financial-insights'
import { FinancialData } from './financial-data'
import { PersonalProfile } from './personal-profile'
import { FinanceChat } from './finance-chat'
import { Landing } from './landing'
import { UnifiedDashboard } from './unified-dashboard'
import { legacyWorkspaceView, loginDestination, workspacePaths } from './workspace-routing'
import { landingArea, personalFinanceAnchor } from './landing-navigation'
import { createAuthSession } from './auth-session'
import { argentinaDate, expenseDate, householdMonth } from './household'
import { MerchantMappings } from './merchant-mappings'
import { Corrections } from './corrections'
import { Modal, PageHead } from './ui'

if ('serviceWorker' in navigator) {
  const wasControlled = Boolean(navigator.serviceWorker.controller)
  let refreshing = false
  navigator.serviceWorker.addEventListener('controllerchange', () => {
    if (wasControlled && !refreshing && window.location.pathname !== '/auth/callback') {
      refreshing = true
      window.location.reload()
    }
  })
  window.addEventListener('load', () => { void navigator.serviceWorker.register('/sw.js').catch(() => { /* The app still works without offline caching. */ }) })
}

type View = 'welcome' | 'splitter' | 'home' | 'groups' | 'settings' | 'panorama' | 'etl' | 'balance' | 'insights' | 'data' | 'movements' | 'salary' | 'investments' | 'profile' | 'connections' | 'mappings' | 'corrections'
type Expense = { title: string; category: string; amount: number; payer: string; date: string }
type GroupSummary = { group_id: string; name: string; currency: string; role?: string; kind?: 'general' | 'household'; legacy_source_key?: string }
type GroupMember = { user_id: string; display_name: string; role: string; active: boolean; claim_state: string }
type GroupExpenseRecord = { expense_id: string; description: string; amount: string; currency: string; category?: string; created_at: string; expense_date?: string; deleted_at?: string; allocations?: Record<string, string>; shares?: Record<string, string>; payers?: { user_id: string; amount: string }[]; paid_by?: string }
type GroupSettlement = { from_user_id: string; to_user_id: string; amount: string }
type Forecast = {
  mode?: 'live' | 'preview'
  data_source?: string
  currency: string
  as_of: string
  period: { history_start: string; history_end: string; forecast_month: string; months_observed: number }
  forecast: { monthly_total: number; recurring_total: number; flexible_total: number; current_month_spent: number; projected_month_end: number; trend_vs_last_month: number | null; confidence: string }
  monthly_history: Array<{ month: string; amount: number }>
  categories: Array<{ category: string; expected_monthly: number; share: number }>
  recurring: Array<{ merchant: string; category: string; expected_monthly: number; typical_charge: number; months_observed: number; observation_rate: number }>
}

const money = new Intl.NumberFormat('es-AR', { style: 'currency', currency: 'ARS', maximumFractionDigits: 0 })
// Public production settings are fallbacks so a missing Vercel build variable
// does not make the deployed application unusable. Vercel/local values override.
const apiBase = import.meta.env.VITE_API_URL || 'https://308jvhhj9f.execute-api.us-east-2.amazonaws.com'
const cognitoDomain = (import.meta.env.VITE_COGNITO_DOMAIN || 'https://divi-expenses-039434644707.auth.us-east-2.amazoncognito.com').replace(/\/$/, '')
const cognitoClientId = import.meta.env.VITE_COGNITO_CLIENT_ID || '132dokn7kaddbfmoba6e9882qq'
const authRedirectUri = import.meta.env.VITE_COGNITO_REDIRECT_URI || 'https://etl-expenses.vercel.app/auth/callback'
const mercadoPagoPublicKey = import.meta.env.VITE_MERCADOPAGO_PUBLIC_KEY || ''
const session = createAuthSession({ config: { domain: cognitoDomain, clientId: cognitoClientId, redirectUri: authRedirectUri, apiBase }, storage: sessionStorage, legacyStorage: localStorage, onExpired: () => window.dispatchEvent(new Event('split-session-expired')) })

type MercadoPagoCardForm = {
  getCardFormData: () => { token?: string }
  unmount?: () => void
}
type MercadoPagoSdk = {
  cardForm: (options: Record<string, unknown>) => MercadoPagoCardForm
}

function loadMercadoPagoSdk(): Promise<void> {
  if ((window as Window & { MercadoPago?: unknown }).MercadoPago) return Promise.resolve()
  return new Promise((resolve, reject) => {
    const current = document.querySelector<HTMLScriptElement>('script[data-mercadopago-sdk]')
    if (current) {
      current.addEventListener('load', () => resolve(), { once: true })
      current.addEventListener('error', () => reject(new Error('No pudimos cargar el formulario seguro de Mercado Pago.')), { once: true })
      return
    }
    const script = document.createElement('script')
    script.src = 'https://sdk.mercadopago.com/js/v2'
    script.async = true
    script.dataset.mercadopagoSdk = 'true'
    script.onload = () => { script.dataset.loaded = 'true'; resolve() }
    script.onerror = () => reject(new Error('No pudimos cargar el formulario seguro de Mercado Pago.'))
    document.head.appendChild(script)
  })
}

async function startCognitoLogin(returnView: View = 'home') {
  window.location.assign(await session.begin(returnView, window.location.origin))
}
async function api(path: string, method = 'GET', body?: unknown) {
  return session.request(path, method, body)
}

function Avatar({ name }: { name: string }) { return <span className="avatar">{name.slice(0, 1).toUpperCase()}</span> }

const viewPaths: Record<View, string> = {
  welcome: '/', splitter: '/dividir', ...workspacePaths,
  etl: '/como-funciona', mappings: '/mapeos',
}
function viewFromLocation(): View {
  const legacy = legacyWorkspaceView(window.location.pathname)
  if (legacy) return legacy
  const landing = landingArea(window.location.pathname, window.location.hash)
  if (landing) return landing
  const pathname = window.location.pathname.replace(/\/$/, '') || '/'
  return (Object.entries(viewPaths).find(([, value]) => value === pathname)?.[0] as View | undefined)
    || (pathname === '/settings' ? 'settings' : 'welcome')
}

function App() {
  const [view, setView] = useState<View>(() => viewFromLocation() === 'welcome' && !window.location.hash && session.hasSession() && !window.location.search ? 'home' : viewFromLocation())
  useEffect(() => {
    if (legacyWorkspaceView(window.location.pathname) || (window.location.pathname === '/' && view === 'home')) window.history.replaceState({}, '', viewPaths[view] + window.location.search)
  }, [])
  const navigate = (nextView: View) => {
    const pool = new URLSearchParams(window.location.search).get('pool')
    window.history.pushState({}, '', viewPaths[nextView] + (pool ? `?pool=${encodeURIComponent(pool)}` : ''))
    setView(nextView)
    window.scrollTo(0, 0)
    if (nextView === 'etl') window.requestAnimationFrame(() => document.getElementById(personalFinanceAnchor)?.scrollIntoView())
  }
  useEffect(() => {
    // /etl and the personal-finance anchor both open the same document.
    if (view === 'etl') {
      const frame = window.requestAnimationFrame(() => document.getElementById(window.location.hash === '#etl-process' ? 'etl-process' : personalFinanceAnchor)?.scrollIntoView())
      return () => window.cancelAnimationFrame(frame)
    }
  }, [view])
  useEffect(() => {
    const onPopState = () => { setView(viewFromLocation()); window.scrollTo(0, 0) }
    window.addEventListener('popstate', onPopState)
    return () => window.removeEventListener('popstate', onPopState)
  }, [])
  const [overlay, setOverlay] = useState<'expense' | 'assistant' | 'premium' | null>(null)
  const [notice, setNotice] = useState('')
  const [groups, setGroups] = useState<GroupSummary[]>([])
  const [groupsStatus, setGroupsStatus] = useState<'loading' | 'ready' | 'error'>('loading')
  const [activeGroupId, setActiveGroupId] = useState('')
  const [groupRefresh, setGroupRefresh] = useState(0)
  const [authenticated, setAuthenticated] = useState(() => session.hasSession())
  const [authMessage, setAuthMessage] = useState('')
  const [authError, setAuthError] = useState(false)
  const [authPending, setAuthPending] = useState(false)
  const notify = (message: string) => { setNotice(message); window.setTimeout(() => setNotice(''), 3200) }
  const authenticate = async (returnView: View = view) => {
    setAuthError(false); setAuthMessage(''); setAuthPending(true)
    try { await startCognitoLogin(returnView) } catch (error) { setAuthError(true); setAuthPending(false); setAuthMessage(error instanceof Error ? error.message : 'No pudimos iniciar sesión.') }
  }
  const signOut = () => {
    session.clear()
    sessionStorage.removeItem('split_open_premium_after_login')
    setAuthenticated(false)
    setOverlay(null)
    setGroups([])
    setActiveGroupId('')
    navigate('welcome')
    setAuthMessage('Sesión cerrada.')
    window.location.assign(session.logoutUrl())
  }
  const openPremium = () => {
    if (authenticated) { setOverlay('premium'); return }
    sessionStorage.setItem('split_open_premium_after_login', 'true')
    void authenticate('settings')
  }
  const openExpense = (groupId = activeGroupId) => {
    if (!authenticated) { void authenticate('groups'); return }
    if (!groupId) { navigate('groups'); notify('Creá o elegí un grupo antes de cargar un gasto.'); return }
    setActiveGroupId(groupId); setOverlay('expense')
  }
  useEffect(() => {
    const callbackUrl = new URL(window.location.href)
    if (callbackUrl.searchParams.get('signin') === '1' && callbackUrl.origin === new URL(authRedirectUri).origin) {
      window.history.replaceState({}, '', '/inicio')
      void authenticate(loginDestination(callbackUrl.searchParams.get('next')) as View)
      return
    }
    if (callbackUrl.pathname !== '/auth/callback') return
    window.history.replaceState({}, '', '/auth/callback')
    setAuthPending(true)
    void session.complete(callbackUrl).then(destination => {
        const nextView = loginDestination(destination) as View
        const resumePremium = sessionStorage.getItem('split_open_premium_after_login') === 'true'
        sessionStorage.removeItem('split_open_premium_after_login')
        window.history.replaceState({}, '', viewPaths[nextView])
        setAuthenticated(true)
        setView(nextView)
        setAuthPending(false); setAuthError(false)
        if (resumePremium) setOverlay('premium')
        setAuthMessage('Sesión iniciada.')
      })
      .catch(error => { setAuthPending(false); setAuthError(true); setAuthMessage(error instanceof Error ? error.message : 'No pudimos iniciar sesión.') })
  }, [])
  useEffect(() => {
    const expired = () => { setAuthenticated(false); setOverlay(null); setAuthError(true); setAuthMessage('Tu sesión venció. Volvé a ingresar para continuar.'); setGroups([]); setActiveGroupId('') }
    window.addEventListener('split-session-expired', expired)
    return () => window.removeEventListener('split-session-expired', expired)
  }, [])
  useEffect(() => {
    if (!authenticated) { setGroups([]); setActiveGroupId(''); return }
    let active = true
    setGroupsStatus('loading')
    void api('/v1/groups').then(result => {
      if (!active) return
      if (!Array.isArray(result)) throw new Error('No pudimos validar tus grupos.')
      setGroups(result as GroupSummary[])
      setActiveGroupId(result[0]?.group_id || '')
      setGroupsStatus('ready')
    }).catch(error => { if (active) { setGroupsStatus('error'); setAuthMessage(error instanceof Error ? error.message : 'No pudimos cargar tus grupos.') } })
    return () => { active = false }
  }, [authenticated])
  useEffect(() => {
    const token = new URLSearchParams(window.location.search).get('invite') || sessionStorage.getItem('split_pending_invite')
    if (!token) return
    if (!authenticated) {
      sessionStorage.setItem('split_pending_invite', token)
      void authenticate('groups')
      return
    }
    void api(`/v1/invitations/${encodeURIComponent(token)}/accept`, 'POST').then(() => {
      sessionStorage.removeItem('split_pending_invite')
      window.history.replaceState({}, '', window.location.pathname)
      notify('Invitación aceptada. El grupo ya aparece en tus grupos.')
      return api('/v1/groups')
    }).then(result => { if (Array.isArray(result)) { setGroups(result as GroupSummary[]); setActiveGroupId(result[0]?.group_id || '') } })
      .catch(error => notify(error instanceof Error ? error.message : 'No pudimos aceptar la invitación.'))
  }, [authenticated])
  return <main className={`product-root ${authenticated ? 'account-layout' : ''}`}>
    <ProductNavigation view={view} authenticated={authenticated} onNavigate={navigate} onLogin={() => void authenticate('home')} onLogout={signOut} onAssistant={() => setOverlay('assistant')} />
    {authPending && <section className="auth-feedback" role="status"><h2>Completando el acceso seguro…</h2><p>Esperá un momento. No cierres esta pestaña.</p></section>}
    {authError && <section className="auth-feedback" role="alert"><h2>No pudimos completar el acceso</h2><p>{authMessage}</p><div><button className="primary" onClick={() => void authenticate(view)}>Volver a ingresar</button><button className="outline" onClick={() => { setAuthError(false); setAuthMessage(''); navigate('welcome') }}>Volver al inicio</button></div></section>}
    {view === 'welcome' || view === 'etl' ? <Landing onStart={() => authenticated ? navigate('home') : void authenticate('home')} onDivide={() => navigate('splitter')} />
    : view === 'splitter' ? <section className="calculator-workspace" aria-label="Dividir una cuenta"><TicketSplitter authenticated={authenticated} onLogin={() => void authenticate('home')} onNavigate={destination => navigate(destination === '/app' ? 'home' : 'welcome')} /></section>
    : <>
      <section className="shell">
        {(view === 'data' || view === 'movements' || view === 'salary' || view === 'investments') && <FinancialData key={view} section={view} authenticated={authenticated} api={api} onLogin={() => void authenticate(view)} onConnections={() => navigate('connections')} />}
        {view === 'insights' && <FinancialInsights authenticated={authenticated} api={api} onLogin={() => void authenticate('insights')} onConnections={() => navigate('connections')} />}
        {view === 'balance' && <FinancialBalance authenticated={authenticated} api={api} onLogin={() => void authenticate('balance')} onConnections={() => navigate('connections')} />}
        {view === 'home' && <UnifiedDashboard authenticated={authenticated} api={api} groups={groups} groupsStatus={groupsStatus} onLogin={() => void authenticate('home')} onBalance={() => navigate('balance')} onGroups={id => { if (id) setActiveGroupId(id); navigate('groups') }} onExpense={() => openExpense()} onConnections={() => navigate('connections')} />}
        {(view === 'profile' || view === 'connections' || view === 'settings') && <PersonalProfile section={view === 'connections' ? 'connections' : 'account'} authenticated={authenticated} api={api} onLogin={() => void authenticate(view)} onGroups={() => navigate('groups')} onAssistant={() => setOverlay('assistant')} />}
        {view === 'settings' && authenticated && <Settings notify={notify} onPremium={openPremium} />}
        {view === 'corrections' && <Corrections authenticated={authenticated} api={api} onLogin={() => void authenticate('corrections')} />}
        {view === 'mappings' && <MerchantMappings authenticated={authenticated} onLogin={() => void authenticate('mappings')} api={api} notify={notify} onBack={() => navigate('data')} />}
        {view === 'groups' && <Groups initialGroupId={activeGroupId} authenticated={authenticated} onLogin={() => void authenticate('groups')} groups={groups} groupsStatus={groupsStatus} refreshSignal={groupRefresh} onRefresh={() => { setGroupsStatus('loading'); void api('/v1/groups').then(result => { if (!Array.isArray(result)) throw new Error('Respuesta inválida'); setGroups(result as GroupSummary[]); setGroupsStatus('ready'); setGroupRefresh(value => value + 1) }).catch(() => { setGroupsStatus('error'); notify('No pudimos actualizar tus grupos.') }) }} onSelectGroup={setActiveGroupId} onExpense={openExpense} />}
        {view === 'panorama' && (authenticated ? <Panorama onConnections={() => navigate('connections')} /> : <section className="card gate"><h1>Proyección</h1><p className="muted">Ingresá para consultar tu historial.</p><button className="primary" onClick={() => void authenticate('panorama')}>Ingresar</button></section>)}
      </section>
    </>}
    {(notice || authMessage && !authError) && <div className="toast" role="status">{notice || authMessage}</div>}
    {overlay === 'expense' && <ExpenseModal groupId={activeGroupId} close={() => setOverlay(null)} submit={() => { setOverlay(null); notify('Gasto agregado y dividido en el grupo.') }} onSaved={() => setGroupRefresh(value => value + 1)} />}
    {overlay === 'assistant' && authenticated && <FinanceChat api={api} close={() => setOverlay(null)} />}
    {overlay === 'premium' && <PremiumModal close={() => setOverlay(null)} notify={notify} />}
  </main>
}

function monthShort(value: string) {
  return new Intl.DateTimeFormat('es-AR', { month: 'short' }).format(new Date(`${value}T12:00:00`)).replace('.', '')
}

function Panorama({ onConnections }: { onConnections: () => void }) {
  const [forecast, setForecast] = useState<Forecast | null>(null)
  const [status, setStatus] = useState<'unavailable' | 'loading' | 'live'>('loading')
  const [message, setMessage] = useState('Cargando tu historial…')
  const reload = async () => {
    setForecast(null); setStatus('loading')
    try {
      const result = await api('/v1/finance/forecast') as Forecast | null
      if (result?.mode === 'live') {
        setForecast(result)
        setStatus('live')
        setMessage(`Datos agregados · ${result.period.months_observed} meses de historia.`)
      } else {
        setStatus('unavailable')
        setMessage('La proyección aún no está habilitada para esta cuenta. Revisá tus fuentes en Conexiones.')
      }
    } catch {
      setStatus('unavailable')
      setMessage('No pudimos conectar tu historial en este momento. Revisá Conexiones o intentá nuevamente.')
    }
  }
  useEffect(() => { void reload() }, [])
  if (!forecast) return <div className="page"><PageHead title="Proyección" /><section className="card"><p role="status">{status === 'loading' ? 'Cargando tu historial…' : message}</p><div className="page-actions"><button className="outline" onClick={() => void reload()} disabled={status === 'loading'}>Reintentar</button>{status === 'unavailable' && <button className="text-link" onClick={onConnections}>Revisar conexiones</button>}</div></section></div>
  const maxHistory = Math.max(...forecast.monthly_history.map(item => item.amount), 1)
  const trend = forecast.forecast.trend_vs_last_month
  const observed = forecast.period.months_observed

  return <div className="page">
    <PageHead title="Proyección" description={`Estimación de ${new Date(`${forecast.period.forecast_month.slice(0, 7)}-01T12:00:00`).toLocaleDateString('es-AR', { month: 'long', year: 'numeric' })} a partir de ${observed} meses de historial. Confianza ${forecast.forecast.confidence}.`}><button className="outline" onClick={() => void reload()}>Actualizar</button></PageHead>
    <section className="stats">
      <article><span>Cierre estimado del mes</span><strong>{money.format(forecast.forecast.projected_month_end)}</strong><small>Ya registrado: {money.format(forecast.forecast.current_month_spent)}{trend === null ? '' : ` · ${trend > 0 ? '+' : ''}${(trend * 100).toFixed(0)}% vs. mes anterior`}</small></article>
      <article><span>Promedio mensual</span><strong>{money.format(forecast.forecast.monthly_total)}</strong></article>
      <article><span>Recurrente</span><strong>{money.format(forecast.forecast.recurring_total)}</strong><small>Pagos que se repiten</small></article>
      <article><span>Variable</span><strong>{money.format(forecast.forecast.flexible_total)}</strong></article>
    </section>
    <section className="card"><h2>Gasto mensual</h2><div className="history-bars">{forecast.monthly_history.map(item => <div key={item.month}><i style={{ height: `${Math.max((item.amount / maxHistory) * 100, 4)}%` }} title={money.format(item.amount)} /><span>{monthShort(item.month)}</span><span className="sr-only">{money.format(item.amount)}</span></div>)}</div></section>
    <div className="two-col">
      <section className="card"><h2>Promedio por categoría</h2><div>{forecast.categories.map(item => <div className="category-row" key={item.category}><span>{item.category}</span><i><em style={{ width: `${Math.round(item.share * 100)}%` }} /></i><strong>{money.format(item.expected_monthly)}</strong></div>)}</div></section>
      <section className="card"><h2>Pagos recurrentes</h2>{forecast.recurring.length ? <div>{forecast.recurring.map(item => <div className="recurring-row" key={`${item.merchant}-${item.category}`}><div><b>{item.merchant}</b><small>{item.category} · {item.months_observed} de {observed} meses</small></div><strong>{money.format(item.expected_monthly)}</strong></div>)}</div> : <p className="empty-state">Con más meses de historial vamos a poder identificarlos.</p>}<small>Se detectan porque se repiten; revisalos antes de darlos por fijos.</small></section>
    </div>
  </div>
}

function Groups({ initialGroupId, authenticated, onLogin, groups, groupsStatus, refreshSignal, onRefresh, onSelectGroup, onExpense }: { initialGroupId: string; authenticated: boolean; onLogin: () => void; groups: GroupSummary[]; groupsStatus: 'loading' | 'ready' | 'error'; refreshSignal: number; onRefresh: () => void; onSelectGroup: (groupId: string) => void; onExpense: (groupId: string) => void }) {
  const [selectedId, setSelectedId] = useState(initialGroupId)
  const [members, setMembers] = useState<GroupMember[]>([])
  const [groupExpenses, setGroupExpenses] = useState<GroupExpenseRecord[]>([])
  const [settlement, setSettlement] = useState<{ balances?: Record<string, string>; settlements?: GroupSettlement[] }>({})
  const [loading, setLoading] = useState(false)
  const [error, setError] = useState('')
  const [creating, setCreating] = useState(false)
  const [groupName, setGroupName] = useState('')
  const [groupKind, setGroupKind] = useState<'general' | 'household'>('general')
  const [month, setMonth] = useState(() => argentinaDate(new Date().toISOString()).slice(0, 7))
  const [userId, setUserId] = useState('')
  const [createError, setCreateError] = useState('')
  const [inviteUrl, setInviteUrl] = useState('')
  const [inviteError, setInviteError] = useState('')
  const selected = groups.find(group => group.group_id === selectedId) || groups[0]

  useEffect(() => { if (selected && selected.group_id !== selectedId) setSelectedId(selected.group_id) }, [groups, selected, selectedId])
  useEffect(() => {
    if (!selected) { setMembers([]); setGroupExpenses([]); setSettlement({}); return }
    let active = true
    setLoading(true); setError('')
    Promise.all([
      api(`/v1/groups/${selected.group_id}/members`),
      api(`/v1/groups/${selected.group_id}/expenses`),
      api(`/v1/groups/${selected.group_id}/settlements`), api('/v1/me'),
    ]).then(([memberRows, expenseRows, settlementResult, me]) => {
      if (!active) return
      setMembers(Array.isArray(memberRows) ? memberRows as GroupMember[] : [])
      setGroupExpenses(Array.isArray(expenseRows) ? expenseRows as GroupExpenseRecord[] : [])
      setSettlement(settlementResult && typeof settlementResult === 'object' ? settlementResult as typeof settlement : {})
      setUserId(typeof me?.user_id === 'string' ? me.user_id : '')
    }).catch(e => { if (active) setError(e instanceof Error ? e.message : 'No pudimos cargar el grupo.') })
      .finally(() => { if (active) setLoading(false) })
    return () => { active = false }
  }, [selected?.group_id, refreshSignal])

  const startCreatingGroup = () => {
    if (!authenticated) { onLogin(); return }
    setCreating(value => !value); setCreateError('')
  }
  const createGroup = async (event: FormEvent) => {
    event.preventDefault(); setCreateError('')
    try {
      const result = await api('/v1/groups', 'POST', { name: groupName.trim(), kind: groupKind }) as GroupSummary | null
      if (!result?.group_id) throw new Error('La API no devolvió el grupo creado. Revisá tu sesión e intentá de nuevo.')
      setGroupName(''); setCreating(false); setSelectedId(result.group_id); onSelectGroup(result.group_id); onRefresh()
    } catch (e) { setCreateError(e instanceof Error ? e.message : 'No se pudo crear el grupo.') }
  }
  const changeKind = async () => {
    if (!selected) return
    setError('')
    try { await api(`/v1/groups/${selected.group_id}`, 'PATCH', { kind: selected.kind === 'household' ? 'general' : 'household' }); onRefresh() }
    catch (failure) { setError(failure instanceof Error ? failure.message : 'No pudimos actualizar el grupo.') }
  }
  const createInvite = async () => {
    if (!selected) return
    setInviteError(''); setInviteUrl('')
    try {
      const result = await api(`/v1/groups/${selected.group_id}/invites`, 'POST') as { token?: string } | null
      if (!result?.token) throw new Error('La API no devolvió una invitación válida.')
      const url = `${window.location.origin}${window.location.pathname}?invite=${encodeURIComponent(result.token)}`
      setInviteUrl(url)
      try { await navigator.clipboard.writeText(url) } catch { /* The link remains selectable below. */ }
    } catch (e) { setInviteError(e instanceof Error ? e.message : 'No se pudo crear la invitación.') }
  }
  const nameFor = (id: string) => members.find(member => member.user_id === id)?.display_name || 'Integrante'
  const balances = Object.entries(settlement.balances || {}).filter(([, amount]) => Number(amount) !== 0)
  const visibleExpenses = groupExpenses.filter(expense => !expense.deleted_at && (selected?.kind !== 'household' || expenseDate(expense).slice(0, 7) === month)).sort((a, b) => expenseDate(b).localeCompare(expenseDate(a)))
  const household = householdMonth(groupExpenses, month, userId)
  const preciseMoney = (amount: number, currency = 'ARS') => /^[A-Z]{3}$/.test(currency) ? new Intl.NumberFormat('es-AR', { style: 'currency', currency, minimumFractionDigits: 2, maximumFractionDigits: 2 }).format(amount) : `${amount.toFixed(2)} ${currency}`

  return <div className="page">
    <PageHead title="Grupos" description="Gastos compartidos, balances y liquidaciones."><button className="primary" onClick={startCreatingGroup}>{authenticated ? 'Crear grupo' : 'Ingresar'}</button></PageHead>
    {creating && <form className="group-create" onSubmit={createGroup}><label>Nombre del grupo<input autoFocus maxLength={80} value={groupName} onChange={event => setGroupName(event.target.value)} placeholder="Ej. Nuestra casa" required minLength={2} /></label><label>Tipo de grupo<select value={groupKind} onChange={event => setGroupKind(event.target.value as 'general' | 'household')}><option value="general">Otros gastos compartidos</option><option value="household">Convivencia</option></select></label><button className="primary" type="submit">Crear grupo</button><button type="button" className="outline" onClick={() => setCreating(false)}>Cancelar</button>{createError && <p className="form-error" role="alert">{createError}</p>}</form>}
    {!authenticated && <section className="card gate"><h2>Ingresá para ver tus grupos</h2><p>Acá vas a encontrar gastos divididos, integrantes, balances y liquidaciones.</p><button className="primary" onClick={onLogin}>Ingresar</button></section>}
    {authenticated && groupsStatus === 'loading' && <p role="status">Cargando tus grupos…</p>}
    {authenticated && groupsStatus === 'error' && <p className="form-error" role="alert">No pudimos cargar tus grupos. <button className="outline" onClick={onRefresh}>Reintentar</button></p>}
    {authenticated && groupsStatus === 'ready' && groups.length === 0 && !loading && <section className="card gate"><h2>Todavía no tenés grupos</h2><p>Creá uno para empezar a cargar gastos compartidos e invitar a tus amigos.</p><button className="primary" onClick={() => setCreating(true)}>Crear mi primer grupo</button></section>}
    {authenticated && groups.length > 0 && <>
      <section className="group-grid">{groups.map(group => <button className={`group-card ${group.group_id === selected?.group_id ? 'selected' : ''}`} onClick={() => { setSelectedId(group.group_id); onSelectGroup(group.group_id) }} key={group.group_id}><div><h2>{group.name}</h2><p>{group.kind === 'household' ? 'Convivencia' : group.legacy_source_key ? 'Grupo migrado · vinculá a sus miembros' : `Grupo activo · ${group.currency}`}</p></div></button>)}</section>
      {selected && <section className="group-detail">
        <header className="group-detail-head"><div><h2>{selected.name}</h2><p>{selected.kind === 'household' ? 'Convivencia · ' : ''}{members.length} integrantes · {selected.currency}</p></div><div><button className="outline" onClick={createInvite}>Invitar</button><button className="outline" onClick={() => onExpense(selected.group_id)}>Agregar gasto</button>{selected.role === 'owner' && <button className="outline" onClick={() => void changeKind()}>{selected.kind === 'household' ? 'Marcar como grupo general' : 'Marcar como convivencia'}</button>}</div></header>
        {inviteUrl && <div className="invite-link" role="status"><b>Link de invitación listo</b><input value={inviteUrl} readOnly aria-label="Link de invitación" /><small>Se copió al portapapeles si tu navegador lo permitió. Es de un solo uso y vence en 7 días.</small></div>}
        {inviteError && <p className="form-error" role="alert">{inviteError}</p>}
        {loading && <p className="empty-state" role="status">Cargando movimientos y balances…</p>}
        {error && <div className="form-error" role="alert">{error} <button className="outline" onClick={onRefresh}>Reintentar</button></div>}
        {!loading && !error && <>
          {selected.kind === 'household' && <article className="group-subpanel"><h3>Gastos de convivencia</h3><label>Mes <input type="month" value={month} onChange={event => setMonth(event.target.value)} /></label>{household.currencies.length ? household.currencies.map(item => <p key={item.currency}>Total compartido: <strong>{preciseMoney(item.total, item.currency)}</strong>{userId && <> · Tu parte: <strong>{item.share === null ? 'Sin datos' : preciseMoney(item.share, item.currency)}</strong></>}</p>) : <p>No hay gastos de convivencia en este mes.</p>}<p>{household.count} gastos</p><p className="muted">Este resumen muestra los gastos cargados en este grupo.</p></article>}
          <div className="group-detail-grid"><article className="group-subpanel"><h3>Integrantes</h3>{members.length ? members.map(member => <div className="member-row" key={member.user_id}><Avatar name={member.display_name} /><div><b>{member.display_name}</b><small>{member.role === 'owner' ? 'Organizador' : 'Integrante'}{member.claim_state === 'pending' ? ' · pendiente de vincular Telegram' : ''}</small></div><span className="pill">{member.active ? 'Activo' : 'Inactivo'}</span></div>) : <p className="empty-state">No hay integrantes para mostrar.</p>}</article>
            <article className="group-subpanel"><h3>Balances</h3>{balances.length ? balances.map(([id, amount]) => <div className="balance-row" key={id}><span>{nameFor(id)}</span><strong className={Number(amount) > 0 ? 'credit' : 'debit'}>{Number(amount) > 0 ? 'recibe ' : 'debe '}{money.format(Math.abs(Number(amount)))}</strong></div>) : <p className="empty-state">Todos están al día por ahora.</p>}{settlement.settlements?.length ? <div className="settlement-list"><h4>Liquidaciones sugeridas</h4>{settlement.settlements.map((item, index) => <div className="balance-row" key={`${item.from_user_id}-${item.to_user_id}-${index}`}><span>{nameFor(item.from_user_id)} → {nameFor(item.to_user_id)}</span><strong>{money.format(Number(item.amount))}</strong></div>)}</div> : null}</article></div>
          <article className="group-subpanel group-ledger"><h3>{selected.kind === 'household' ? 'Gastos del mes' : 'Gastos'} <span>{visibleExpenses.length}</span></h3>{visibleExpenses.length ? visibleExpenses.map(expense => <div className="expense" key={expense.expense_id}><div><h3>{expense.description}</h3><p>{expense.category || 'Otro'} · {expenseDate(expense)}{(expense.payers?.length || expense.paid_by) ? ` · Pagó ${expense.payers?.map(payer => nameFor(payer.user_id)).join(', ') || nameFor(expense.paid_by || '')}` : ''}</p></div><strong>{preciseMoney(Number(expense.amount), expense.currency)}</strong></div>) : <p className="empty-state">No hay gastos para mostrar.</p>}</article>
        </>}
      </section>}
    </>}
  </div>
}

function Activity({ expenses }: { expenses: Expense[] }) { return <><div className="page-title"><div><span className="kicker">TODO EN ORDEN</span><h1>Actividad</h1></div><button className="outline">⇩ Exportar</button></div><div className="filters"><input placeholder="Buscar gastos…" /><button className="selected">Todos</button><button>Comida</button><button>Transporte</button><button>Compras</button></div><section className="total-bar"><span>Total gastado</span><strong>{money.format(expenses.reduce((a, e) => a + e.amount, 0))}</strong></section><div className="timeline">{expenses.map((expense, index) => <article className="expense" key={`${expense.title}${index}`}><span className={`category c${index}`}>{expense.category === 'Comida' ? '⌇' : '⌁'}</span><div><h3>{expense.title}</h3><p>{expense.category} · {expense.date}</p></div><div><strong>{money.format(expense.amount)}</strong><p>Pagó {expense.payer}</p></div></article>)}</div></> }

function Wallet({ onPremium }: { onPremium: () => void }) { return <><div className="page-title"><div><span className="kicker">TU RESUMEN FINANCIERO</span><h1>Mi billetera</h1></div><button className="outline">⚙ Ajustes</button></div><section className="wallet-banner"><div><span className="crown">♔</span><span className="kicker">PLAN GRATUITO</span><h2>Tu dinero ya habla.<br />Escuchalo completo.</h2><p>Wallet Premium suma patrones, historial ilimitado y exportaciones.</p></div><div className="wallet-stats"><span>5</span><p>escaneos<br />restantes</p></div><button onClick={onPremium}>Ver plan Premium</button></section><section className="blurred-ledger"><div><span>INGRESOS</span><strong>$ 1.820.000</strong></div><div><span>GASTOS</span><strong>$ 928.400</strong></div><div><span>AHORRO</span><strong>$ 891.600</strong></div></section></> }

function Settings({ notify, onPremium }: { notify: (message: string) => void; onPremium: () => void }) { return <section className="card" style={{ marginTop: 16 }}><h2>Plan y cobros</h2><p className="muted">Estas acciones requieren que el servicio de pagos esté configurado.</p><div className="page-actions"><button className="outline" onClick={onPremium}>Ver suscripción</button><button className="outline" onClick={() => { api('/v1/mercadopago/oauth/start', 'POST').then((result: any) => { if (result?.authorization_url) window.location.href = result.authorization_url; else notify('El servicio no devolvió un enlace para conectar Mercado Pago.') }).catch(() => notify('No pudimos iniciar la conexión con Mercado Pago.')) }}>Conectar Mercado Pago</button></div></section> }

function ExpenseModal({ groupId, close, submit, onSaved }: { groupId: string; close: () => void; submit: (expense: Expense) => void; onSaved: () => void }) {
  const [amount, setAmount] = useState(''); const [description, setDescription] = useState(''); const [members, setMembers] = useState<GroupMember[]>([]); const [participants, setParticipants] = useState<string[]>([]); const [error, setError] = useState(''); const [saving, setSaving] = useState(false)
  const [expenseDateValue, setExpenseDateValue] = useState(() => argentinaDate(new Date().toISOString()))
  const [paidBy, setPaidBy] = useState('')
  useEffect(() => { let active = true; api(`/v1/groups/${groupId}/members`).then(result => { if (!active) return; const rows = Array.isArray(result) ? result as GroupMember[] : []; setMembers(rows); setParticipants(rows.filter(member => member.active || member.claim_state === 'pending').map(member => member.user_id)) }).catch(e => { if (active) setError(e instanceof Error ? e.message : 'No pudimos cargar los integrantes.') }); return () => { active = false } }, [groupId])
  const send = async (event: FormEvent) => {
    event.preventDefault(); setError('')
    const normalizedAmount = amount.includes(',') ? amount.replace(/\./g, '').replace(',', '.') : /^\d{1,3}(\.\d{3})+$/.test(amount) ? amount.replace(/\./g, '') : amount
    const amountValue = Number(normalizedAmount)
    if (!description.trim() || !Number.isFinite(amountValue) || amountValue <= 0 || !participants.length) { setError('Completá descripción, monto válido y al menos un participante.'); return }
    setSaving(true)
    try {
      const result = await api(`/v1/groups/${groupId}/expenses`, 'POST', { amount: normalizedAmount, description: description.trim(), participants, split_method: 'equal', category: 'Otro', expense_date: expenseDateValue, ...(paidBy ? { paid_by: paidBy } : {}) }) as GroupExpenseRecord | null
      if (!result?.expense_id) throw new Error('No se confirmó el gasto. Verificá tu sesión e intentá de nuevo.')
      onSaved(); submit({ title: result.description, category: result.category || 'Otro', amount: Number(result.amount), payer: 'Vos', date: 'ahora' })
    } catch (e) { setError(e instanceof Error ? e.message : 'No se pudo guardar el gasto.') }
    finally { setSaving(false) }
  }
  return <Modal title="Nuevo gasto" subtitle="El monto se divide en partes iguales entre las personas seleccionadas." close={close}><form className="expense-form" onSubmit={send}><label>Monto<input autoFocus value={amount} onChange={e => setAmount(e.target.value.replace(/[^0-9.,]/g, ''))} placeholder="$ 0" inputMode="decimal" required /></label><label>Descripción<input value={description} onChange={e => setDescription(e.target.value)} placeholder="¿Qué pagaron?" required /></label><label>Fecha<input type="date" value={expenseDateValue} onChange={event => setExpenseDateValue(event.target.value)} required /></label><label>¿Quién pagó?<select value={paidBy} onChange={event => setPaidBy(event.target.value)}><option value="">Yo</option>{members.filter(member => member.active).map(member => <option key={member.user_id} value={member.user_id}>{member.display_name}</option>)}</select></label><fieldset><legend>Dividir entre</legend>{members.length ? members.filter(member => member.active || member.claim_state === 'pending').map(member => <label className="member-check" key={member.user_id}><input type="checkbox" checked={participants.includes(member.user_id)} onChange={event => setParticipants(current => event.target.checked ? [...current, member.user_id] : current.filter(id => id !== member.user_id))} /><Avatar name={member.display_name} /> {member.display_name}</label>) : <p className="empty-state">Cargando integrantes…</p>}</fieldset>{error && <p className="form-error" role="alert">{error}</p>}<button className="primary" type="submit" disabled={saving || members.length === 0}>{saving ? 'Guardando…' : 'Confirmar gasto'}</button></form></Modal>
}


function PremiumModal({ close, notify }: { close: () => void; notify: (message: string) => void }) {
  const [formLoading, setFormLoading] = useState(true)
  const [submitting, setSubmitting] = useState(false)
  const [error, setError] = useState('')

  useEffect(() => {
    let active = true
    let cardForm: MercadoPagoCardForm | undefined
    if (!mercadoPagoPublicKey) {
      setFormLoading(false)
      setError('Falta configurar VITE_MERCADOPAGO_PUBLIC_KEY en Vercel para habilitar el formulario seguro.')
      return () => { active = false }
    }
    void loadMercadoPagoSdk().then(() => {
      if (!active) return
      const sdk = (window as Window & { MercadoPago?: MercadoPagoSdk }).MercadoPago
      if (!sdk) throw new Error('No pudimos iniciar el formulario de Mercado Pago.')
      cardForm = sdk.cardForm({
        amount: '3000',
        iframe: true,
        form: {
          id: 'premium-card-checkout',
          cardNumber: { id: 'premium-card-number', placeholder: 'Número de tarjeta' },
          expirationDate: { id: 'premium-card-expiry', placeholder: 'MM/YY' },
          securityCode: { id: 'premium-card-security', placeholder: 'Código de seguridad' },
          cardholderName: { id: 'premium-cardholder-name', placeholder: 'Nombre como aparece en la tarjeta' },
          issuer: { id: 'premium-card-issuer', placeholder: 'Banco emisor' },
          installments: { id: 'premium-card-installments', placeholder: 'Cuotas' },
          identificationType: { id: 'premium-id-type', placeholder: 'Tipo de documento' },
          identificationNumber: { id: 'premium-id-number', placeholder: 'Número de documento' },
          cardholderEmail: { id: 'premium-cardholder-email', placeholder: 'Correo electrónico' },
        },
        callbacks: {
          onFormMounted: (mountError: unknown) => {
            if (!active) return
            setFormLoading(false)
            if (mountError) setError('No se pudo cargar el formulario de Mercado Pago. Cerralo y volvé a intentar.')
          },
          onSubmit: async (event: Event) => {
            event.preventDefault()
            if (!active) return
            setError('')
            setSubmitting(true)
            try {
              const cardToken = cardForm?.getCardFormData().token
              if (!cardToken) throw new Error('Completá los datos de la tarjeta para continuar.')
              const result = await api('/v1/premium/checkout', 'POST', { card_token_id: cardToken }) as { status?: string; subscription_id?: string } | null
              if (String(result?.status || '').toLowerCase() === 'authorized') {
                notify('Mercado Pago autorizó la suscripción. Premium ya está activo.')
                close()
              } else {
                setError(`Mercado Pago recibió la solicitud, pero la suscripción aún no está autorizada${result?.status ? ` (estado: ${result.status})` : ''}.`)
              }
            } catch (submitError) {
              if (active) setError(submitError instanceof Error ? submitError.message : 'No pudimos completar la suscripción.')
            } finally {
              if (active) setSubmitting(false)
            }
          },
        },
      })
    }).catch(loadError => {
      if (active) { setFormLoading(false); setError(loadError instanceof Error ? loadError.message : 'No pudimos cargar Mercado Pago.') }
    })
    return () => { active = false; cardForm?.unmount?.() }
  }, [])

  return <Modal title="Plan Premium" subtitle="$3.000 ARS / mes · 60 días sin cargo" close={close}>
    <section className="premium-in-modal"><h3>Incluye</h3><ul><li>30 escaneos de tickets por mes</li><li>Wallet personal completa</li><li>Exportar a CSV e historial ilimitado</li><li>Soporte prioritario</li></ul></section>
    <form id="premium-card-checkout" className="mp-card-form" onSubmit={event => event.preventDefault()}>
      <label className="mp-field">Número de tarjeta<div id="premium-card-number" className="mp-card-frame" /></label>
      <div className="mp-field-row"><label className="mp-field">Vencimiento<div id="premium-card-expiry" className="mp-card-frame" /></label><label className="mp-field">Código de seguridad<div id="premium-card-security" className="mp-card-frame" /></label></div>
      <label className="mp-field">Titular<input id="premium-cardholder-name" autoComplete="cc-name" /></label>
      <div className="mp-field-row"><label className="mp-field">Banco emisor<select id="premium-card-issuer" defaultValue=""><option value="" disabled>Seleccionar</option></select></label><label className="mp-field">Cuotas<select id="premium-card-installments" defaultValue=""><option value="" disabled>Seleccionar</option></select></label></div>
      <div className="mp-field-row"><label className="mp-field">Documento<select id="premium-id-type" defaultValue=""><option value="" disabled>Tipo</option></select></label><label className="mp-field">Número de documento<input id="premium-id-number" autoComplete="off" /></label></div>
      <label className="mp-field">Correo electrónico<input id="premium-cardholder-email" type="email" autoComplete="email" /></label>
      <small>Los datos de tarjeta se capturan en campos seguros de Mercado Pago; Split solo recibe el token temporal.</small>
      {formLoading && <p className="mp-form-status" role="status">Cargando formulario seguro…</p>}
      {error && <p className="form-error" role="alert">{error}</p>}
      <button className="primary" type="submit" disabled={!mercadoPagoPublicKey || formLoading || submitting}>{submitting ? 'Enviando a Mercado Pago…' : 'Activar 60 días gratis'}</button>
    </form>
  </Modal>
}

createRoot(document.getElementById('root')!).render(<App />)
