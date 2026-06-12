import { defineStore } from 'pinia'

/** Wallet courant de l'enchérisseur, partagé entre les pages (enchère + SSE). */
export const useSessionStore = defineStore('session', () => {
  const wallet = ref('')

  function setWallet(value: string) {
    wallet.value = value.trim()
  }

  return { wallet, setWallet }
})
