<template>
  <div class="flex flex-col gap-7">
    <header>
      <h1 class="ethnocentric text-[clamp(24px,3vw,34px)] m-0">Enchères</h1>
      <p class="text-muted text-sm mt-1.5">
        <code class="text-foreground">GET /encheres/{produit}</code> — enchères de la vague en cours
        pour un produit.
      </p>
    </header>

    <section class="surface p-[18px] flex flex-col gap-4">
      <div class="flex items-end gap-3 flex-wrap">
        <div class="flex flex-col gap-1.5">
          <label class="text-muted text-xs uppercase tracking-[0.08em]">Produit (id)</label>
          <input v-model.number="produit" class="input w-40" type="number" min="0" @keyup.enter="load">
        </div>
        <button class="secondary-btn" type="button" :disabled="pending" @click="load">
          {{ pending ? 'Chargement…' : 'Charger' }}
        </button>
        <label class="flex items-center gap-2 text-sm text-muted ml-auto cursor-pointer">
          <input v-model="autoRefresh" type="checkbox"> Rafraîchir auto (1 s)
        </label>
      </div>

      <div class="surface--soft p-3.5">
        <div class="flex items-center justify-between mb-3 gap-2 flex-wrap">
          <span class="text-muted text-xs uppercase tracking-[0.08em]">{{ bids.length }} enchère(s)</span>
          <span v-if="leader" class="pill-badge text-accent-2">
            meneur · {{ leader.wallet }} · {{ leader.montant }}
          </span>
        </div>

        <table v-if="bids.length" class="w-full text-sm border-collapse">
          <thead class="text-muted text-xs uppercase tracking-[0.08em]">
            <tr>
              <th class="text-left py-1.5 font-medium">seq</th>
              <th class="text-left font-medium">wallet</th>
              <th class="text-right font-medium">montant</th>
              <th class="text-right font-medium">timestamp</th>
            </tr>
          </thead>
          <tbody>
            <tr
              v-for="b in sortedBids"
              :key="b.seq"
              class="border-t border-line"
              :class="b.seq === leader?.seq ? 'text-accent-2' : ''"
            >
              <td class="py-2">{{ b.seq }}</td>
              <td class="truncate max-w-[200px]">{{ b.wallet }}</td>
              <td class="text-right font-semibold">{{ b.montant }}</td>
              <td class="text-right text-muted">{{ formatTime(b.timestamp) }}</td>
            </tr>
          </tbody>
        </table>

        <p v-else class="text-muted-2 text-sm py-4 text-center">
          Aucune enchère pour ce produit (vague en cours vide, ou produit jamais enchéri).
        </p>

        <p v-if="error" class="text-danger text-sm mt-2">{{ error }}</p>
      </div>
    </section>
  </div>
</template>

<script setup lang="ts">
import type { EntreeEnchere } from '~/types/auction'

useHead({ title: 'Enchères' })

const { fetchBids } = useAuctionApi()

const produit = ref(1)
const bids = ref<EntreeEnchere[]>([])
const error = ref<string | null>(null)
const pending = ref(false)
const autoRefresh = ref(false)
let timer: ReturnType<typeof setInterval> | null = null

const sortedBids = computed(() =>
  [...bids.value].sort((a, b) => b.montant - a.montant || a.seq - b.seq),
)
const leader = computed(() => sortedBids.value[0] ?? null)

async function load() {
  error.value = null
  pending.value = true
  try {
    bids.value = await fetchBids(produit.value)
  }
  catch (e) {
    error.value = e instanceof Error ? e.message : 'Échec du chargement.'
    bids.value = []
  }
  finally {
    pending.value = false
  }
}

function formatTime(ts: string) {
  return new Date(ts).toLocaleTimeString('fr-FR', { hour12: false })
}

watch(autoRefresh, (on) => {
  if (on) timer = setInterval(load, 1000)
  else if (timer) { clearInterval(timer); timer = null }
})

onMounted(load)
onBeforeUnmount(() => { if (timer) clearInterval(timer) })
</script>
