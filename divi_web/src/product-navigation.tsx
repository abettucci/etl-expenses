import { useState, type MouseEvent, type ReactNode } from 'react'
import { ArrowLeftRight, Banknote, ChartColumn, ChartPie, Database, House, LineChart, LogOut, Menu, MessageSquare, PencilLine, Plug, Settings, Split, Tags, TrendingUp, User, Users, type LucideIcon } from 'lucide-react'

export type Destination = 'welcome' | 'etl' | 'home' | 'insights' | 'movements' | 'balance' | 'salary' | 'investments' | 'panorama' | 'data' | 'corrections' | 'mappings' | 'groups' | 'splitter' | 'connections' | 'profile' | 'settings'
type Item = { to: Destination; href: string; label: string; icon: LucideIcon }

const HOME: Item = { to: 'home', href: '/inicio', label: 'Inicio', icon: House }
const GROUPS: { title: string; items: Item[] }[] = [
  { title: 'Mis finanzas', items: [
    { to: 'movements', href: '/finanzas/movimientos', label: 'Movimientos', icon: ArrowLeftRight },
    { to: 'insights', href: '/finanzas/analisis', label: 'Gastos', icon: ChartPie },
    { to: 'balance', href: '/finanzas/balance', label: 'Balance', icon: ChartColumn },
    { to: 'panorama', href: '/finanzas/proyeccion', label: 'Proyección', icon: LineChart },
    { to: 'salary', href: '/finanzas/sueldo', label: 'Sueldo', icon: Banknote },
    { to: 'investments', href: '/finanzas/inversiones', label: 'Inversiones', icon: TrendingUp },
  ] },
  { title: 'Compartido', items: [
    { to: 'groups', href: '/grupos', label: 'Grupos', icon: Users },
    { to: 'splitter', href: '/dividir', label: 'Dividir una cuenta', icon: Split },
  ] },
  { title: 'Configuración', items: [
    { to: 'corrections', href: '/corregir', label: 'Corregir datos', icon: PencilLine },
    { to: 'data', href: '/finanzas/datos', label: 'Datos', icon: Database },
    { to: 'mappings', href: '/mapeos', label: 'Comercios', icon: Tags },
    { to: 'connections', href: '/conexiones', label: 'Conexiones', icon: Plug },
  ] },
]
const ACCOUNT: Item[] = [
  { to: 'profile', href: '/perfil', label: 'Mi perfil', icon: User },
  { to: 'settings', href: '/ajustes', label: 'Ajustes', icon: Settings },
]

export function ProductNavigation({ view, authenticated, onNavigate, onLogin, onLogout, onAssistant }: {
  view: string; authenticated: boolean; onNavigate: (destination: Destination) => void; onLogin: () => void; onLogout: () => void; onAssistant: () => void
}) {
  const [open, setOpen] = useState(false)
  function follow(event: MouseEvent<HTMLAnchorElement>, destination: Destination) {
    if (event.button !== 0 || event.metaKey || event.ctrlKey || event.shiftKey || event.altKey) return
    event.preventDefault(); setOpen(false); onNavigate(destination)
  }
  const link = (item: Item, extra?: ReactNode) => <a key={item.to} href={item.href} aria-current={view === item.to ? 'page' : undefined} onClick={event => follow(event, item.to)}><item.icon size={17} aria-hidden="true" />{extra ?? item.label}</a>
  const brand = <a className="brand" href={authenticated ? '/inicio' : '/'} onClick={event => follow(event, authenticated ? 'home' : 'welcome')}><span className="brand-mark" aria-hidden="true" />split</a>

  if (!authenticated) return <header className="public-nav">{brand}
    <a href="/dividir" onClick={event => follow(event, 'splitter')}>Dividir una cuenta</a>
    <button className="primary" onClick={onLogin}>Ingresar</button>
  </header>

  const assistant = <button className="side-button" onClick={() => { setOpen(false); onAssistant() }}><MessageSquare size={17} aria-hidden="true" />Asistente</button>
  const logout = <button className="side-button" onClick={onLogout}><LogOut size={17} aria-hidden="true" />Cerrar sesión</button>
  const all = <>{GROUPS.map(group => <div key={group.title}><p className="side-group">{group.title}</p>{group.items.map(item => link(item))}</div>)}</>
  const tabs = [HOME, GROUPS[0].items[0], GROUPS[0].items[1], GROUPS[1].items[0]]

  return <>
    <nav className="side" aria-label="Navegación principal">{brand}{link(HOME)}{all}
      <div className="side-foot">{assistant}{ACCOUNT.map(item => link(item))}{logout}</div>
    </nav>
    <header className="topbar">{brand}<button className="outline" onClick={onAssistant}><MessageSquare size={15} aria-hidden="true" />Asistente</button></header>
    <nav className="tabbar" aria-label="Accesos principales">{tabs.map(item => link(item))}
      <button aria-expanded={open} onClick={() => setOpen(value => !value)}><Menu size={17} aria-hidden="true" />Más</button>
    </nav>
    {open && <nav className="sheet" aria-label="Todas las secciones">{all}{ACCOUNT.map(item => link(item))}{logout}</nav>}
  </>
}
