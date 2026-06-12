<template>
  <div class="flex flex-col gap-7">
    <header>
      <h1 class="ethnocentric text-[clamp(24px,3vw,34px)] m-0">Enchérir</h1>
      <p class="text-muted text-sm mt-1.5">
        <code class="text-foreground">POST /encherir</code> — réception immédiate en mémoire (202),
        confirmation poussée en direct via SSE.
      </p>
    </header>

    <section class="grid grid-cols-[minmax(0,1fr)_minmax(320px,0.8fr)] max-lg:grid-cols-1 gap-[18px]">
      <!-- Formulaire d'enchère -->
      <form class="surface p-[18px] flex flex-col gap-4" @submit.prevent="submit">
        <div class="flex flex-col gap-1.5">
          <label class="text-muted text-xs uppercase tracking-[0.08em]">Wallet</label>
          <input v-model="wallet" class="input" type="text" placeholder="tz1abc...">
          <span class="text-muted-2 text-xs">Identifiant simulé, partagé avec le canal SSE et la barre du haut.</span>
        </div>

        <div class="grid grid-cols-2 max-md:grid-cols-1 gap-3">
          <div class="flex flex-col gap-1.5">
            <label class="text-muted text-xs uppercase tracking-[0.08em]">Produit (id)</label>
            <input v-model.number="produit" class="input" type="number" min="0" placeholder="1">
          </div>
          <div class="flex flex-col gap-1.5">
            <label class="text-muted text-xs uppercase tracking-[0.08em]">Montant</label>
            <input v-model.number="montant" class="input" type="number" min="1" placeholder="100">
          </div>
        </div>

        <div class="flex items-center gap-3 flex-wrap">
          <button class="primary-btn" type="submit" :disabled="pending">
            {{ pending ? 'Envoi…' : 'Placer l\'enchère' }}
          </button>
          <button class="ghost-btn" type="button" @click="montant = (Number(montant) || 0) + 10">+10</button>
        </div>

        <p v-if="feedback" class="text-sm" :class="feedback.ok ? 'text-success' : 'text-danger'">
          {{ feedback.message }}
        </p>
      </form>

      <!-- Confirmations SSE -->
      <section class="surface p-[18px] flex flex-col gap-3 min-h-[340px]">
        <header class="flex items-center justify-between gap-2">
          <h2 class="text-sm font-semibold">Confirmations SSE</h2>
          <span class="pill-badge" :class="sseConnected ? 'text-success' : 'text-muted'">
            {{ sseConnected ? 'connecté' : (wallet ? 'connexion…' : 'wallet requis') }}
          </span>
        </header>

        <div class="flex-1 overflow-y-auto flex flex-col gap-2">
          <p v-if="!events.length" class="text-muted-2 text-sm">Aucune confirmation pour l'instant.</p>
          <article
            v-for="(e, i) in events"
            :key="i"
            class="surface--soft p-2.5 flex items-center gap-3 text-sm flex-wrap"
          >
            <span class="pill-badge" :class="e.type === 'flushed' ? 'text-accent-2' : 'text-verified'">{{ e.type }}</span>
            <span>produit <strong>{{ e.produit }}</strong></span>
            <span>montant <strong>{{ e.montant }}</strong></span>
            <span v-if="e.type === 'flushed'" class="text-muted">seq {{ e.seq }} · vague {{ e.wave }}</span>
            <span v-if="e.type === 'received'" class="ml-auto text-muted-2 text-xs">{{ formatTime(e.timestamp) }}</span>
          </article>
        </div>
      </section>
    </section>
  </div>
</template>

<script setup lang="ts">
import type { BidEvent } from '~/types/auction'

useHead({ title: 'Enchérir' })

const session = useSessionStore()
const { placeBid } = useAuctionApi()

const wallet = computed({
  get: () => session.wallet,
  set: (v: string) => session.setWallet(v),
})
const produit = ref(1)
const montant = ref(100)
const pending = ref(false)
const feedback = ref<{ ok: boolean, message: string } | null>(null)

async function submit() {
  feedback.value = null
  if (!wallet.value.trim()) {
    feedback.value = { ok: false, message: 'Wallet requis.' }
    return
  }
  if (!Number.isInteger(produit.value) || produit.value < 0) {
    feedback.value = { ok: false, message: 'Produit invalide (entier ≥ 0).' }
    return
  }
  if (!montant.value || montant.value < 1) {
    feedback.value = { ok: false, message: 'Montant doit être ≥ 1.' }
    return
  }

  pending.value = true
  try {
    const res = await placeBid({ wallet: wallet.value.trim(), produit: produit.value, montant: montant.value })
    feedback.value = { ok: true, message: `Enchère « ${res.status} » à ${formatTime(res.timestamp)}.` }
  }
  catch (e) {
    feedback.value = { ok: false, message: extractError(e) }
  }
  finally {
    pending.value = false
  }
}

// ── Flux SSE (confirmations received / flushed du wallet courant) ──
const events = ref<BidEvent[]>([])
const sseConnected = ref(false)
let source: EventSource | null = null

function connectSse(w: string) {
  disconnectSse()
  if (!w) return
  source = new EventSource(`/api/sse?wallet=${encodeURIComponent(w)}`)
  source.onopen = () => { sseConnected.value = true }
  source.onerror = () => { sseConnected.value = false }
  source.onmessage = (ev) => {
    try {
      const data = JSON.parse(ev.data) as BidEvent
      events.value.unshift(data)
      if (events.value.length > 50) events.value.pop()
    }
    catch { /* ignore keep-alive / payload non-JSON */ }
  }
}

function disconnectSse() {
  source?.close()
  source = null
  sseConnected.value = false
}

function formatTime(ts: string) {
  return new Date(ts).toLocaleTimeString('fr-FR', { hour12: false })
}

function extractError(e: unknown): string {
  const err = e as { data?: { message?: string }, statusMessage?: string, message?: string }
  return err?.data?.message || err?.statusMessage || err?.message || 'Échec de l\'envoi.'
}

onMounted(() => { if (wallet.value) connectSse(wallet.value) })
watch(() => session.wallet, (w) => connectSse(w))
onBeforeUnmount(disconnectSse)
</script>
