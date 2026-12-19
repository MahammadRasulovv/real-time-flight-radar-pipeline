import L from 'leaflet'

function toEpoch(value) {
  if (value == null) return null
  if (typeof value === 'number') return Number.isFinite(value) ? value : null
  if (typeof value !== 'string') return null

  const numeric = Number(value)
  if (Number.isFinite(numeric)) return numeric

  const timestamp = Date.parse(
    /(Z|[+-]\d{2}:\d{2})$/i.test(value) ? value : `${value}Z`,
  )
  return Number.isNaN(timestamp) ? null : timestamp / 1000
}

export function project(a, nowSec) {
  const lat = Number(a.latitude)
  const lon = Number(a.longitude)
  if (!Number.isFinite(lat) || !Number.isFinite(lon)) return null

  const t0 = toEpoch(a.time_position) ?? nowSec
  const dt = Math.min(Math.max(nowSec - t0, 0), 120)
  const dist = (Number(a.velocity) || 0) * dt
  const rad = ((Number(a.true_track) || 0) * Math.PI) / 180
  const dLat = (dist * Math.cos(rad)) / 111320
  const dLon = (dist * Math.sin(rad)) / (111320 * Math.cos((lat * Math.PI) / 180))
  const position = [lat + dLat, lon + dLon]
  return position.every(Number.isFinite) ? position : null
}

export const ALT_BANDS = [
  { max: 1000, color: '#ff595e', label: '< 1 km' },
  { max: 3000, color: '#ff924c', label: '1–3 km' },
  { max: 6000, color: '#ffca3a', label: '3–6 km' },
  { max: 9000, color: '#8ac926', label: '6–9 km' },
  { max: Infinity, color: '#1982c4', label: '> 9 km' },
]

export function altColor(alt) {
  if (alt == null) return '#9aa5b1'
  return ALT_BANDS.find((b) => alt < b.max).color
}

const cache = new Map()
export function planeIcon(angle, color, selected) {
  const a = Math.round(angle / 5) * 5
  const key = `${a}|${color}|${selected}`
  if (!cache.has(key)) {
    const size = selected ? 34 : 26
    const stroke = selected ? '#ffffff' : '#0b1220'
    cache.set(
      key,
      L.divIcon({
        className: 'plane',
        html: `<svg width="${size}" height="${size}" viewBox="0 0 24 24" style="transform:rotate(${a}deg)"><path fill="${color}" stroke="${stroke}" stroke-width="${selected ? 1.4 : 0.8}" d="M12 2l2 7 8 4v2l-8-2v5l2 2v2l-4-1-4 1v-2l2-2v-5l-8 2v-2l8-4z"/></svg>`,
        iconSize: [size, size],
        iconAnchor: [size / 2, size / 2],
      }),
    )
  }
  return cache.get(key)
}
