import { useEffect, useState } from 'react'

export function useLiveData() {
  const [data, setData] = useState({ aircraft: [], metrics: null })
  const [connected, setConnected] = useState(false)

  useEffect(() => {
    const es = new EventSource('/api/stream')
    es.onopen = () => setConnected(true)
    es.onmessage = (e) => {
      setConnected(true)
      setData(JSON.parse(e.data))
    }
    es.onerror = () => setConnected(false)
    return () => es.close()
  }, [])

  return { ...data, connected }
}

export function useNow(intervalMs = 1000) {
  const [now, setNow] = useState(() => Date.now() / 1000)
  useEffect(() => {
    const id = setInterval(() => setNow(Date.now() / 1000), intervalMs)
    return () => clearInterval(id)
  }, [intervalMs])
  return now
}
