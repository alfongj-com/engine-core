// Node.js 22, server side only. Read a bounded page from your durable outbox.
// Persist the exact request and ID before sending. A reply is not finality.
import { setTimeout as sleep } from "node:timers/promises"

function validateId(id) {
  if (typeof id !== "string" || id === "noop" || !/^[a-z0-9][a-z0-9._:-]{0,127}$/i.test(id)) {
    throw new Error("Expected a stable Engine ID")
  }
  return id
}

function prepare(request) {
  const body = JSON.stringify(request, (_, value) => {
    if (typeof value === "number" && !Number.isSafeInteger(value)) {
      throw new RangeError("Use safe integer fields and hex strings for large EVM values")
    }
    return value
  })
  const { idempotencyKey: id, chainId } = JSON.parse(body)
  validateId(id)
  if (Number.isSafeInteger(chainId) && chainId > 0) {
    return { id, body, family: "evm", network: `evm:${chainId}` }
  }
  if (["solana:mainnet", "solana:devnet", "solana:local"].includes(chainId)) {
    return { id, body, family: "solana", network: chainId }
  }
  throw new Error("Unknown chain ID")
}

function retryDelay(header) {
  if (header === null) return 0
  return /^\d+$/.test(header) ? Number(header) * 1000 : Date.parse(header) - Date.now()
}

function connection(origin, token, pool) {
  const url = new URL(origin)
  const local = ["127.0.0.1", "[::1]"].includes(url.hostname)
  if (url.href !== url.origin + "/" ||
      !(url.protocol === "https:" || (url.protocol === "http:" && local))) {
    throw new Error("Use a private HTTPS origin or loopback HTTP")
  }
  if (typeof token !== "string" || !/^[!-~]+$/.test(token) ||
      typeof pool !== "string" || !/^[a-z0-9][a-z0-9_-]{0,63}$/i.test(pool)) {
    throw new Error("Missing token or invalid pool")
  }
  const headers = new Headers({ "content-type": "application/json", "x-engine-signing-token": token })
  return { endpoint: `${url.origin}/v1/pools/${pool}`, headers }
}

/** One read-only snapshot. A null entry means unknown or outside this pool.
 * Split 413 pages or use GET on one ID. Discard the whole page on failure.
 */
export async function readPoolPage({ origin, token, pool }, transactionIds) {
  const { endpoint, headers } = connection(origin, token, pool)
  if (!Array.isArray(transactionIds) || transactionIds.length < 1 || transactionIds.length > 32) {
    throw new RangeError("Provide 1–32 IDs")
  }
  const ids = Array.from(transactionIds, validateId)
  const response = await fetch(`${endpoint}/statuses`, {
    method: "POST", headers, body: JSON.stringify({ transactionIds: ids }),
    redirect: "manual", signal: AbortSignal.timeout(10_000),
  })
  if (response.status !== 200) {
    await response.body?.cancel()
    throw Object.assign(new Error(`Engine status page returned ${response.status}`),
      { status: response.status, retryAfter: response.headers.get("retry-after") })
  }
  const { result } = JSON.parse(await response.text(), (_, value) => {
    if (typeof value === "number" && !Number.isSafeInteger(value)) throw new RangeError("Unsafe integer in response")
    return value
  })
  if (!Array.isArray(result) || result.length !== ids.length ||
      result.some((row, i) => row !== null &&
        (row.transactionId !== ids[i] || row.pool !== pool || !row.signerAddress ||
         !["admitted", "attempted", "quarantined", "terminal"].includes(row.state) ||
         (row.state === "terminal"
           ? !["success", "reverted", "preparationFailed"].includes(row.outcome)
           : row.outcome !== undefined)))) {
    throw new Error("Inconsistent status page")
  }
  return result
}

/** Return one result per row, in input order. Keep all unconfirmed rows. */
export async function submitPool({ origin, token, pool, concurrency = 16 }, requests) {
  const { endpoint, headers } = connection(origin, token, pool)
  if (!Number.isInteger(concurrency) || concurrency < 1 || concurrency > 32) {
    throw new RangeError("Choose 1–32 concurrent requests")
  }
  const rows = Array.from(requests, prepare)
  if (new Set(rows.map(row => row.id)).size !== rows.length) throw new Error("Repeated outbox ID")
  const outcomes = new Array(rows.length)

  async function submit({ id, body, family, network }) {
    for (let attempt = 0; ; attempt++) {
      let response, payload
      try {
        response = await fetch(`${endpoint}/${family}`, {
          method: "POST", headers, body, redirect: "manual", signal: AbortSignal.timeout(10_000),
        })
        payload = await response.json()
      } catch {
        // A lost response may hide a commit. Reuse the serialized body.
      }
      const status = response?.status
      const result = payload?.result
      if (status === 202 && result?.transactionId === id && result.pool === pool &&
          result.chainId === network && typeof result.signerAddress === "string" && result.signerAddress) {
        return { id, assignment: result }
      }
      const type = payload?.error?.details?.type
      const retryAfter = response?.headers.get("retry-after") ?? null
      // Keep callers spread out even when they see the same Retry-After.
      const delay = Math.max(0, retryDelay(retryAfter)) + (1 + Math.random()) * 100 * 2 ** attempt
      const retry = !response || status === 408 || status === 429 || status >= 500 ||
        (status === 202 && !payload)
      if (!retry || type === "RECOVERY_REQUIRED" || attempt === 3 || !(delay <= 10_000)) {
        return { id, assignment: null, status, type, retryAfter }
      }
      await sleep(delay)
    }
  }

  const queue = rows.entries()
  async function worker() {
    for (const [i, row] of queue) outcomes[i] = await submit(row)
  }
  await Promise.all(Array.from({ length: Math.min(concurrency, rows.length) }, worker))
  return outcomes
}
