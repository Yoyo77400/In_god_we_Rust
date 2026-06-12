<template>
  <div class="min-h-screen grid place-items-center p-6">
    <div class="surface p-8 text-center max-w-md">
      <h1 class="ethnocentric text-4xl mb-2">{{ error.statusCode }}</h1>
      <p class="text-muted mb-5">{{ error.statusMessage || 'Une erreur est survenue.' }}</p>
      <button class="primary-btn" @click="handleError">Retour aux enchères</button>
    </div>
  </div>
</template>

<script setup lang="ts">
import type { NuxtError } from '#app'

defineProps<{ error: NuxtError }>()

const handleError = () => clearError({ redirect: '/encherir' })
</script>
