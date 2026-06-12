import tailwindcss from '@tailwindcss/vite'

// https://nuxt.com/docs/api/configuration/nuxt-config
export default defineNuxtConfig({
  compatibilityDate: '2025-07-15',
  devtools: { enabled: true },
  css: ['@/assets/styles/main.css'],

  // Front de test sur 3001 : le back Rust écoute déjà sur 3000.
  devServer: { port: 3001 },

  modules: ['@pinia/nuxt', '@nuxt/fonts', '@nuxt/icon'],

  // Base du back Rust. Le front l'appelle via /api/* (proxy Nitro, cf.
  // server/routes/api/[...path].ts) pour rester same-origin et éviter CORS.
  // Override : NUXT_AUCTION_API_BASE
  runtimeConfig: {
    auctionApiBase: 'http://localhost:3000',
  },

  // '/' renvoie vers la page principale d'enchère.
  routeRules: {
    '/': { redirect: '/encherir' },
  },

  // Base graphique reprise du front Actify : Ethnocentric (titres) + Inter (corps).
  fonts: {
    adobe: {
      id: ['hos5ftm'],
    },
    families: [
      { name: 'Ethnocentric', provider: 'adobe', global: true },
      { name: 'Inter', provider: 'google', weights: [400, 500, 600, 700], global: true },
    ],
  },

  vite: {
    plugins: [tailwindcss()],
  },
})
