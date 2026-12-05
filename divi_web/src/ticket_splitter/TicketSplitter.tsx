import { lazy, Suspense } from 'react'
import { NavigationProvider } from './navigation'
import './classic.css'

const Splitter = lazy(() => import('./Splitter'))

export function TicketSplitter({ onNavigate }: { authenticated: boolean; onLogin: () => void; onNavigate: (destination: string) => void }) {
  return <div id="ticket-splitter"><NavigationProvider navigate={onNavigate}>
    <Suspense fallback={<p className="p-8 text-center" role="status">Abriendo tus divisiones…</p>}><Splitter /></Suspense>
  </NavigationProvider></div>
}
