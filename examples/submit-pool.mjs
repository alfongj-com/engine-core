// Node.js 22, server side only. Read a bounded page from your durable outbox.
// Persist the exact request and ID before sending. A reply is not finality.
import { setTimeout as sleep } from "node:timers/promises"
import { isDeepStrictEqual } from "node:util"

const solanaChains = ["solana:mainnet", "solana:devnet", "solana:local"]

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
  if (solanaChains.includes(chainId)) {
    return { id, body, family: "solana", network: chainId }
  }
  throw new Error("Unknown chain ID")
}

function retryDelay(header) {
  if (header === null) return 0
  return /^\d+$/.test(header) ? Number(header) * 1000 : Date.parse(header) - Date.now()
}

const maxReplyBytes = 1024 * 1024

class ResponseTooLarge extends Error {
  constructor() { super("Engine response exceeds 1 MiB") }
}

async function readJson(response) {
  if (Number(response.headers.get("content-length")) > maxReplyBytes) {
    await response.body?.cancel()
    throw new ResponseTooLarge()
  }
  // Fetch can decompress a response and the peer can omit Content-Length.
  // Throwing from for-await cancels the stream, including chunked bodies.
  let length = 0
  const chunks = []
  for await (const chunk of response.body ?? []) {
    length += chunk.byteLength
    if (length > maxReplyBytes) throw new ResponseTooLarge()
    chunks.push(chunk)
  }
  const text = new TextDecoder("utf-8", { fatal: true }).decode(Buffer.concat(chunks, length))
  try {
    return JSON.parse(text, (_, value) => {
      if (typeof value === "number" && !Number.isSafeInteger(value)) throw new RangeError("Unsafe integer in response")
      return value
    })
  } catch (error) {
    if (error instanceof RangeError) throw error
    throw new SyntaxError("Invalid Engine JSON response")
  }
}

// Never include the URL, token, raw body, exception message or stack.
function diagnostic(error) {
  if (error instanceof ResponseTooLarge) return "RESPONSE_TOO_LARGE"
  const code = error?.cause?.code
  if (["ETIMEDOUT", "ECONNRESET", "ECONNREFUSED", "EAI_AGAIN", "ENOTFOUND", "EHOSTUNREACH",
       "ENETUNREACH", "UND_ERR_CONNECT_TIMEOUT", "UND_ERR_SOCKET", "UND_ERR_HEADERS_TIMEOUT",
       "UND_ERR_BODY_TIMEOUT", "CERT_HAS_EXPIRED", "ERR_TLS_CERT_ALTNAME_INVALID",
       "UNABLE_TO_VERIFY_LEAF_SIGNATURE", "SELF_SIGNED_CERT_IN_CHAIN",
       "DEPTH_ZERO_SELF_SIGNED_CERT"].includes(code)) return code
  const name = error?.name
  return ["TimeoutError", "AbortError", "TypeError", "RangeError", "SyntaxError"].includes(name)
    ? name : "TRANSPORT_ERROR"
}

function connection(origin, token, pool) {
  if (process.env.NODE_USE_ENV_PROXY === "1" ||
      process.execArgv.some(arg => /^--use[-_]env[-_]proxy(?:=|$)/.test(arg)) ||
      /--use[-_]env[-_]proxy/.test(process.env.NODE_OPTIONS ?? "")) {
    throw new Error("Disable Node environment proxies before using a signing token")
  }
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

function senderShape(address, evm) {
  return typeof address === "string" && (evm
    ? /^0x[0-9a-f]{40}$/i.test(address)
    : /^[1-9A-HJ-NP-Za-km-z]{32,44}$/.test(address))
}

// Check the public shape. Compare the chain and sender with your saved
// assignment before applying a terminal result to an outbox row.
function consistent(row, id, pool) {
  if (row === null) return true
  if (row.transactionId !== id || row.pool !== pool) return false
  const { chainId, state, outcome, nonce, signature, transactionHash, slot, blockNumber, depth } = row
  const evm = typeof chainId === "string" && /^evm:[1-9]\d*$/.test(chainId)
  if (!senderShape(row.signerAddress, evm) || (!evm && !solanaChains.includes(chainId))) return false

  const settled = outcome === "success" || outcome === "reverted"
  if (state === "terminal") {
    if (!settled && outcome !== "preparationFailed") return false
  } else if (outcome !== undefined || !["admitted", "attempted", "quarantined"].includes(state)) {
    return false
  }
  const signed = settled || state === "attempted" || state === "quarantined"
  const number = value => Number.isSafeInteger(value) && value >= 0
  if (depth !== undefined && !(evm && settled && number(depth))) return false
  if (evm) {
    return signature === undefined && slot === undefined &&
      (settled ? number(blockNumber) : blockNumber === undefined) &&
      (signed ? number(nonce) && typeof transactionHash === "string" && /^0x[0-9a-f]{64}$/i.test(transactionHash)
              : nonce === undefined && transactionHash === undefined)
  }
  return nonce === undefined && transactionHash === undefined && blockNumber === undefined &&
    (settled ? number(slot) : slot === undefined) &&
    (signed ? typeof signature === "string" && /^[1-9A-HJ-NP-Za-km-z]{64,88}$/.test(signature) : signature === undefined)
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
  const { result } = await readJson(response)
  if (!Array.isArray(result) || result.length !== ids.length ||
      result.some((row, i) => !consistent(row, ids[i], pool) ||
        !isDeepStrictEqual(row, result[ids.indexOf(ids[i])]))) {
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
  const halt = new AbortController()

  async function submit({ id, body, family, network }) {
    for (let attempt = 0; ; attempt++) {
      let response, payload, diagnosticCode
      try {
        response = await fetch(`${endpoint}/${family}`, {
          method: "POST", headers, body, redirect: "manual", signal: AbortSignal.timeout(10_000),
        })
        payload = await readJson(response)
      } catch (error) {
        // A lost response may hide a commit. Reuse the serialized body.
        diagnosticCode = diagnostic(error)
      }
      const status = response?.status
      const result = payload?.result
      const reason = typeof payload?.error === "string" ? payload.error : payload?.error?.details?.type
      const type = typeof reason === "string" && /^[a-z][a-z0-9_]{0,95}$/i.test(reason) ? reason : undefined
      if (type === "RECOVERY_REQUIRED") halt.abort()
      if (status === 202 && payload?.error === undefined && result?.transactionId === id && result.pool === pool &&
          result.chainId === network && senderShape(result.signerAddress, family === "evm")) {
        return { id, assignment: result }
      }
      const retryAfter = response?.headers.get("retry-after") ?? null
      // Keep callers spread out even when they see the same Retry-After.
      const delay = Math.max(0, retryDelay(retryAfter)) + (1 + Math.random()) * 100 * 2 ** attempt
      const failure = { id, assignment: null, status, type, retryAfter, diagnostic: diagnosticCode }
      const retry = !response || [408, 429, 502, 503, 504].includes(status) || (status === 202 && !payload)
      if (!retry || type === "RPC_CONFIG_ERROR" || diagnosticCode === "RESPONSE_TOO_LARGE" ||
          halt.signal.aborted || attempt === 3 || !(delay <= 10_000)) return failure
      try {
        await sleep(delay, undefined, { signal: halt.signal })
      } catch (error) {
        if (!halt.signal.aborted) throw error
      }
      // Retain the actual failure for a row already sent. It may have committed.
      if (halt.signal.aborted) return failure
    }
  }

  const queue = rows.entries()
  async function worker() {
    for (const [i, row] of queue) {
      outcomes[i] = halt.signal.aborted
        ? { id: row.id, assignment: null, type: "RECOVERY_REQUIRED", skipped: true }
        : await submit(row)
    }
  }
  await Promise.all(Array.from({ length: Math.min(concurrency, rows.length) }, worker))
  return outcomes
}
