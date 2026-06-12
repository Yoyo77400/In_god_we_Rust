<template>
  <header class="flex items-center justify-between gap-[18px] mb-[18px] max-md:flex-col max-md:items-stretch">
    <div class="surface--soft min-w-[280px] w-[min(100%,420px)] h-11 px-3 flex items-center gap-2.5 max-md:w-full">
      <Icon name="ph:wallet" class="text-muted text-lg shrink-0" />
      <input
        v-model="walletInput"
        class="flex-1 bg-transparent border-0 outline-none text-foreground placeholder:text-muted"
        type="text"
        placeholder="Wallet courant (ex: tz1abc...)"
        aria-label="Wallet courant"
        @input="onInput"
      />
      <span v-if="session.wallet" class="pill-badge text-success">actif</span>
    </div>

    <div class="flex items-center gap-2.5 max-md:justify-end">
      <ServerStatusPill />
    </div>
  </header>
</template>

<script setup lang="ts">
const STORAGE_KEY = 'igwr-wallet'

const session = useSessionStore()
const walletInput = ref(session.wallet)

function onInput() {
  session.setWallet(walletInput.value)
}

onMounted(() => {
  const saved = localStorage.getItem(STORAGE_KEY)
  if (saved) {
    session.setWallet(saved)
    walletInput.value = saved
  }
})

watch(
  () => session.wallet,
  (w) => {
    if (w !== walletInput.value) walletInput.value = w
    if (import.meta.client) localStorage.setItem(STORAGE_KEY, w)
  },
)
</script>
