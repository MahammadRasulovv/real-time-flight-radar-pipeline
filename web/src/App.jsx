import { useMemo, useState } from 'react'
import { MapContainer, TileLayer, Marker, Tooltip, useMapEvents } from 'react-leaflet'
import { useLiveData, useNow } from './hooks.js'
import { project, altColor, planeIcon } from './plane.js'
import { KpiPanel, DetailPanel, Legend } from './Panels.jsx'

function MapEvents({ onBackgroundClick }) {
  const map = useMapEvents({
    click: onBackgroundClick,
    zoomstart: () => map.getContainer().classList.add('zooming'),
    zoomend: () => map.getContainer().classList.remove('zooming'),
  })
  return null
}

export default function App() {
  const { aircraft, metrics, connected } = useLiveData()
  const now = useNow(1000)
  const [selectedId, setSelectedId] = useState(null)

  const selected = useMemo(
    () => aircraft.find((a) => a.icao24 === selectedId) || null,
    [aircraft, selectedId],
  )

  return (
    <div className="layout">
      <aside className="sidebar">
        <h1>✈ Live Flights</h1>
        <div className={`status ${connected ? 'ok' : 'down'}`}>
          {connected ? 'Canlı bağlantı' : 'Bağlantı yoxdur, yenidən qoşulur…'}
        </div>

        <KpiPanel metrics={metrics} />

        {selected ? (
          <DetailPanel aircraft={selected} onClose={() => setSelectedId(null)} />
        ) : (
          <p className="hint">Detallar üçün xəritədə təyyarəyə klik et.</p>
        )}

        <Legend />
      </aside>

      <main className="map-wrap">
        <MapContainer center={[40.3, 47.5]} zoom={7} zoomControl={true}>
          <TileLayer
            url="https://tile.openstreetmap.org/{z}/{x}/{y}.png"
            attribution="© OpenStreetMap contributors"
            maxZoom={19}
          />
          <MapEvents onBackgroundClick={() => setSelectedId(null)} />
          {aircraft.map((a) => {
            const pos = project(a, now)
            if (!pos) return null
            const isSel = a.icao24 === selectedId
            return (
              <Marker
                key={a.icao24}
                position={pos}
                icon={planeIcon(Number(a.true_track) || 0, altColor(a.baro_altitude), isSel)}
                zIndexOffset={isSel ? 1000 : 0}
                eventHandlers={{ click: () => setSelectedId(a.icao24) }}
              >
                <Tooltip>{a.callsign || a.icao24}</Tooltip>
              </Marker>
            )
          })}
        </MapContainer>
      </main>
    </div>
  )
}
