// Horloge serveur partagée : se cale sur `GET /status`, puis tique localement
// pour déduire la phase du pipeline (vagues de 10 s, flush 100 ms) sans
// matraquer le back. Source unique consommée par la topbar et le monitoring.

/** Durée d'une vague avant clôture (contrat back : clôture toutes les 10 s). */
const WAVE_DURATION_MS = 10_000
/** Période du flush mémoire → disque (contrat back). */
const FLUSH_PERIOD_MS = 100
/** Fréquence de resynchro sur l'horloge serveur. */
const RESYNC_PERIOD_MS = 5_000
/** Granularité du tick local. */
const TICK_PERIOD_MS = 100

let clockStarted = false

export function useServerClock() {
  const { fetchStatus } = useAuctionApi()

  const online = useState('clock-online', () => false)
  const startedAt = useState<number | null>('clock-started-at', () => null)
  const offsetMs = useState('clock-offset', () => 0)
  const tick = useState('clock-tick', () => 0)
  const lastError = useState<string | null>('clock-error', () => null)

  async function sync() {
    try {
      const status = await fetchStatus()
      startedAt.value = new Date(status.started_at).getTime()
      offsetMs.value = new Date(status.now).getTime() - Date.now()
      online.value = true
      lastError.value = null
    } catch (e) {
      online.value = false
      lastError.value = e instanceof Error ? e.message : 'injoignable'
    }
  }

  // Démarrage unique côté client : une synchro + un tick partagés pour toute l'app.
  if (import.meta.client && !clockStarted) {
    clockStarted = true
    tick.value = Date.now()
    sync()
    setInterval(sync, RESYNC_PERIOD_MS)
    setInterval(() => {
      tick.value = Date.now()
    }, TICK_PERIOD_MS)
  }

  const serverNow = computed(() => tick.value + offsetMs.value)
  const uptimeMs = computed(() =>
    startedAt.value ? Math.max(0, serverNow.value - startedAt.value) : 0,
  )
  const waveIndex = computed(() => Math.floor(uptimeMs.value / WAVE_DURATION_MS))
  const msIntoWave = computed(() => uptimeMs.value % WAVE_DURATION_MS)
  const msToWaveClose = computed(() => WAVE_DURATION_MS - msIntoWave.value)
  const waveProgress = computed(() => msIntoWave.value / WAVE_DURATION_MS)

  return {
    online,
    startedAt,
    serverNow,
    uptimeMs,
    waveIndex,
    msIntoWave,
    msToWaveClose,
    waveProgress,
    lastError,
    sync,
    WAVE_DURATION_MS,
    FLUSH_PERIOD_MS,
  }
}
