export function Landing({ onStart, onDivide }: { onStart: () => void; onDivide: () => void }) {
  return <div className="landing">
    <section className="landing-hero">
      <h1>Tus gastos y tus cuentas compartidas, en un solo lugar</h1>
      <p>Seguí lo que entra y lo que sale cada mes, y dividí gastos con tu casa o tus amigos.</p>
      <div className="hero-cta"><button className="primary" onClick={onStart}>Entrar a mi cuenta</button><button className="outline" onClick={onDivide}>Dividir una cuenta sin registro</button></div>
    </section>
    <section className="feature-grid">
      <article className="card"><h2>Finanzas personales</h2><p>Movimientos de tus bancos y billeteras, gastos por categoría, balance mensual y proyección.</p></article>
      <article className="card"><h2>Grupos</h2><p>Quién pagó, cuánto le toca a cada uno y qué transferencias cierran las cuentas.</p></article>
      <article className="card"><h2>Telegram</h2><p>Cargá un gasto por texto, audio o foto y preguntá por tus consumos desde el chat.</p></article>
    </section>
    <section id="finanzas-personales" aria-labelledby="how-title">
      <h2 id="how-title">Cómo funciona</h2>
      <ol className="steps" id="etl-process">
        <li><h3>Llegan los comprobantes</h3><p>Avisos del banco, reportes de billeteras, tickets y mensajes al bot.</p></li>
        <li><h3>Se ordenan</h3><p>Se unifican fechas, monedas, comercios y categorías. Podés corregir cómo se clasifica cada comercio.</p></li>
        <li><h3>Los consultás</h3><p>En la web o por Telegram, con avisos cuando un gasto sube más de lo que definiste.</p></li>
      </ol>
    </section>
  </div>
}
