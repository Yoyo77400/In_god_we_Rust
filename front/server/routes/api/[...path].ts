// Proxy same-origin vers le back Rust : /api/<route> -> <auctionApiBase>/<route>.
// Évite CORS et reflète l'archi prod du front Actify (proxy /api/**).
// Compatible streaming SSE (proxyRequest pipe la réponse telle quelle).
export default defineEventHandler((event) => {
  const { auctionApiBase } = useRuntimeConfig()
  const path = (event.context.params?.path as string | undefined) ?? ''
  const { search } = getRequestURL(event)
  return proxyRequest(event, `${auctionApiBase}/${path}${search}`)
})
