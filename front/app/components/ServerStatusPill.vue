<template>
  <div class="pill-badge" :class="online ? 'text-success' : 'text-danger'">
    <span
      class="inline-block w-2 h-2 rounded-full shrink-0"
      :class="online ? 'bg-success' : 'bg-danger'"
    />
    <span v-if="online">Back en ligne · vague #{{ waveIndex }} · clôture {{ secondsToClose }}s</span>
    <span v-else>Back hors ligne</span>
  </div>
</template>

<script setup lang="ts">
const { online, waveIndex, msToWaveClose } = useServerClock()
const secondsToClose = computed(() => Math.ceil(msToWaveClose.value / 1000))
</script>
