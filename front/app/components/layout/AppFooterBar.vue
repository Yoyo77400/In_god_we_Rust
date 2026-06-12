<template>
  <footer class="flex justify-between gap-4 flex-wrap mt-7 pt-5 border-t border-line text-xs text-muted">
    <div class="flex gap-3.5 flex-wrap">
      <span>In God We Rust — front de test des enchères</span>
    </div>
    <p>© {{ year }} · base graphique Actify</p>
  </footer>
</template>

<script setup lang="ts">
const year = new Date().getFullYear()
</script>
