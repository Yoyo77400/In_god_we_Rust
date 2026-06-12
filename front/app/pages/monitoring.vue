<template>
  <div class="flex flex-col gap-7">
    <header>
      <h1 class="ethnocentric text-[clamp(24px,3vw,34px)] m-0">Monitoring</h1>
      <p class="text-muted text-sm mt-1.5">
        <code class="text-foreground">GET /status</code> — référentiel temporel du serveur et phase
        du pipeline (vagues 10 s, flush 100 ms), déduite côté client.
      </p>
    </header>

    <div v-if="!online" class="surface p-4 border-l-4 border-danger flex flex-col gap-1">
      <strong class="text-danger">Back hors ligne.</strong>
      <span class="text-muted text-sm">
        Démarre le serveur Rust :
        <code class="text-foreground">cd back-rust ; $env:SKIP_MINUTE_ALIGN=1 ; cargo run</code>
      </span>
      <span v-if="lastError" class="text-muted-2 text-xs">Détail : {{ lastError }}</span>
    </div>

    <section class="grid grid-cols-3 max-md:grid-cols-1 gap-[18px]">
      <div class="surface p-[18px]">
        <span class="label">Démarré à</span>
        <strong class="text-lg">{{ fmt(startedAt) }}</strong>
      </div>
      <div class="surface p-[18px]">
        <span class="label">Horloge serveur</span>
        <strong class="text-lg tabular-nums">{{ fmt(serverNow) }}</strong>
      </div>
      <div class="surface p-[18px]">
        <span class="label">Uptime</span>
        <strong class="text-lg tabular-nums">{{ uptimeLabel }}</strong>
      </div>
    </section>

    <section class="surface p-[18px] flex flex-col gap-4">
      <header class="flex items-center justify-between gap-2">
        <h2 class="text-sm font-semibold">Vague courante — cycle de clôture (10 s)</h2>
        <span class="pill-badge text-accent">vague #{{ waveIndex }}</span>
      </header>

      <div class="h-3 rounded-full bg-panel-3 overflow-hidden">
        <div
          class="h-full bg-accent"
          :style="{ width: (waveProgress * 100).toFixed(1) + '%' }"
        />
      </div>

      <div class="flex justify-between text-sm text-muted tabular-nums">
        <span>{{ (msIntoWave / 1000).toFixed(1) }}s écoulées</span>
        <span>clôture dans <strong class="text-foreground">{{ (msToWaveClose / 1000).toFixed(1) }}s</strong></span>
      </div>

      <div class="flex items-center gap-2 text-sm text-muted">
        <span
          class="inline-block w-2.5 h-2.5 rounded-full"
          :class="flushOn ? 'bg-success' : 'bg-panel-3'"
        />
        Flush mémoire → disque toutes les {{ FLUSH_PERIOD_MS }} ms
      </div>
    </section>

    <section class="surface p-[18px] text-sm text-muted leading-relaxed">
      <h2 class="text-sm font-semibold text-foreground mb-2">Pipeline</h2>
      <ol class="list-decimal ml-5 flex flex-col gap-1">
        <li>Réception <code class="text-foreground">POST /encherir</code> → mémoire (202 immédiat).</li>
        <li>Flush parallélisé par produit toutes les {{ FLUSH_PERIOD_MS }} ms.</li>
        <li>Clôture de vague toutes les 10 s → hash + ancrage blockchain simulé + vainqueur.</li>
        <li>Diffusion des vainqueurs via <code class="text-foreground">GET /gagnants</code>.</li>
      </ol>
    </section>
  </div>
</template>

<script setup lang="ts">
useHead({ title: 'Monitoring' })

const {
  online, startedAt, serverNow, uptimeMs,
  waveIndex, msIntoWave, msToWaveClose, waveProgress,
  lastError, FLUSH_PERIOD_MS,
} = useServerClock()

const uptimeLabel = computed(() => {
  const total = Math.floor(uptimeMs.value / 1000)
  const minutes = Math.floor(total / 60)
  const seconds = total % 60
  return `${minutes}m ${seconds.toString().padStart(2, '0')}s`
})

// Clignote à chaque période de flush pour matérialiser le rythme 100 ms.
const flushOn = computed(() => Math.floor(msIntoWave.value / FLUSH_PERIOD_MS) % 2 === 0)

function fmt(ms: number | null) {
  if (!ms) return '—'
  return new Date(ms).toLocaleTimeString('fr-FR', { hour12: false })
}
</script>

<style scoped>
.label {
  display: block;
  color: var(--color-muted);
  font-size: 11px;
  text-transform: uppercase;
  letter-spacing: 0.08em;
  margin-bottom: 6px;
}
</style>
