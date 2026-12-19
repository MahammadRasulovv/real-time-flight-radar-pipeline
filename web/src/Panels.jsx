import { ALT_BANDS } from './plane.js'

const fmt = (v, suffix = '') =>
  v == null ? '–' : `${Number(v).toLocaleString('en-US')}${suffix}`

function Card({ label, value }) {
  return (
    <div className="card">
      <div className="v">{value}</div>
      <div className="l">{label}</div>
    </div>
  )
}

function Sparkline({ values, width = 288, height = 56 }) {
  if (!values || values.length < 2) {
    return <div className="spark-empty">Data toplanır…</div>
  }
  const min = Math.min(...values)
  const max = Math.max(...values)
  const span = max - min || 1
  const pts = values
    .map((v, i) => {
      const x = (i / (values.length - 1)) * width
      const y = height - 4 - ((v - min) / span) * (height - 8)
      return `${x.toFixed(1)},${y.toFixed(1)}`
    })
    .join(' ')
  return (
    <svg width={width} height={height} viewBox={`0 0 ${width} ${height}`}>
      <polyline points={pts} fill="none" stroke="#4cc9f0" strokeWidth="2" />
    </svg>
  )
}

export function KpiPanel({ metrics }) {
  const n = metrics?.now
  const hist = metrics?.history ?? []
  return (
    <section>
      <div className="cards">
        <Card label="Aktiv uçuşlar" value={fmt(n?.active_flights)} />
        <Card label="Orta hündürlük" value={fmt(n?.avg_altitude_m, ' m')} />
        <Card label="Orta sürət" value={fmt(n?.avg_speed_kmh, ' km/h')} />
        <Card label="Anomaliyalar" value={fmt(n?.anomalies)} />
      </div>
      <h3>Aktiv uçuşlar (son 1 saat)</h3>
      <Sparkline values={hist.map((h) => h.active_flights)} />
    </section>
  )
}

export function DetailPanel({ aircraft: a, onClose }) {
  const rows = [
    ['ICAO24', a.icao24],
    ['Ölkə', a.origin_country || '–'],
    ['Hündürlük', a.baro_altitude != null ? `${Math.round(a.baro_altitude)} m` : '–'],
    ['Sürət', a.velocity != null ? `${Math.round(a.velocity * 3.6)} km/h` : '–'],
    ['İstiqamət', a.true_track != null ? `${Math.round(a.true_track)}°` : '–'],
    ['Şaquli sürət', a.vertical_rate != null ? `${Number(a.vertical_rate).toFixed(1)} m/s` : '–'],
  ]
  return (
    <section className="detail">
      <div className="detail-head">
        <h2>{a.callsign || a.icao24}</h2>
        <button onClick={onClose} aria-label="Bağla">✕</button>
      </div>
      <dl>
        {rows.map(([k, v]) => (
          <div key={k} className="row">
            <dt>{k}</dt>
            <dd>{v}</dd>
          </div>
        ))}
      </dl>
    </section>
  )
}

export function Legend() {
  return (
    <section>
      <h3>Hündürlük</h3>
      <ul className="legend">
        {ALT_BANDS.map((b) => (
          <li key={b.label}>
            <span className="dot" style={{ background: b.color }} />
            {b.label}
          </li>
        ))}
      </ul>
    </section>
  )
}
