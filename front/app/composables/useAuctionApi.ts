import type { BidAccepted, BidPayload, EntreeEnchere, ServerStatus, Winner } from '~/types/auction'

// Toutes les routes passent par /api/* (proxy Nitro vers le back Rust).
export function useAuctionApi() {
  const placeBid = (body: BidPayload) =>
    $fetch<BidAccepted>('/api/encherir', { method: 'POST', body })

  const fetchBids = (produit: number) =>
    $fetch<EntreeEnchere[]>(`/api/encheres/${produit}`)

  const fetchWinners = () => $fetch<Winner[]>('/api/gagnants')

  const fetchStatus = () => $fetch<ServerStatus>('/api/status')

  return { placeBid, fetchBids, fetchWinners, fetchStatus }
}
