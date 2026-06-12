<template>
  <div class="flex flex-col gap-7">
    <header>
      <h1 class="ethnocentric text-[clamp(24px,3vw,34px)] m-0">Gagnants</h1>
      <p class="text-muted text-sm mt-1.5">
        <code class="text-foreground">GET /gagnants</code> — vainqueurs des vagues clôturées
        (cache vide tant que la clôture 10 s n'a pas tourné).
      </p>
    </header>

    <section class="surface p-[18px] flex flex-col gap-4">
      <div class="flex items-center gap-3 flex-wrap">
        <button class="secondary-btn" type="button" :disabled="pending" @click="load">
          {{ pending ? 'Chargement…' : 'Rafraîchir' }}
        </button>
        <label class="flex items-center gap-2 text-sm text-muted ml-auto cursor-pointer">
          <input v-model="autoRefresh" type="checkbox"> Rafraîchir auto (2 s)
        </label>
      </div>

      <div class="surface--soft p-3.5">
        <table v-if="winners.length" class="w-full text-sm border-collapse">
          <thead class="text-muted text-xs uppercase tracking-[0.08em]">
            <tr>
              <th class="text-left py-1.5 font-medium">produit</th>
              <th class="text-left font-medium">wallet</th>
              <th class="text-right font-medium">montant</th>
              <th class="text-right font-medium">timestamp</th>
            </tr>
          </thead>
          <tbody>
            <tr v-for="(w, i) in winners" :key="i" class="border-t border-line">
              <td class="py-2 font-semibold">{{ w.produit }}</td>
              <td class="truncate max-w-[220px]">{{ w.wallet }}</td>
              <td class="text-right font-semibold text-accent-2">{{ w.montant }}</td>
              <td class="text-right text-muted">{{ formatTime(w.timestamp) }}</td>
            </tr>
          </tbody>
        </table>

        <div v-else class="text-center py-8">
          <Icon name="ph:trophy" class="text-4xl text-muted-2" />
          <p class="text-muted-2 text-sm mt-2">Aucun gagnant pour le moment.</p>
        </div>

        <p v-if="error" class="text-danger text-sm mt-2">{{ error }}</p>
      </div>
    </section>
  </div>
</template>

<script setup lang="ts">
import type { Winner } from '~/types/auction'

useHead({ title: 'Gagnants' })

const { fetchWinners } = useAuctionApi()

const winners = ref<Winner[]>([])
const error = ref<string | null>(null)
const pending = ref(false)
const autoRefresh = ref(false)
let timer: ReturnType<typeof setInterval> | null = null

async function load() {
  error.value = null
  pending.value = true
  try {
    winners.value = await fetchWinners()
  }
  catch (e) {
    error.value = e instanceof Error ? e.message : 'Échec du chargement.'
    winners.value = []
  }
  finally {
    pending.value = false
  }
}

function formatTime(ts: string) {
  return new Date(ts).toLocaleTimeString('fr-FR', { hour12: false })
}

watch(autoRefresh, (on) => {
  if (on) timer = setInterval(load, 2000)
  else if (timer) { clearInterval(timer); timer = null }
})

onMounted(load)
onBeforeUnmount(() => { if (timer) clearInterval(timer) })
</script>
