import assert from "node:assert/strict"
import http from "node:http"
import { once } from "node:events"
import { gzipSync } from "node:zlib"
import { test } from "node:test"
import { readPoolPage, submitPool } from "./submit-pool.mjs"

const evmSender = "0x" + "1a".repeat(20)
const solSender = "1".repeat(32)

function row(id, chainId = 31337) {
  return typeof chainId === "number"
    ? { chainId, idempotencyKey: id, transaction: { data: "0x01", value: "0x1" } }
    : { chainId, idempotencyKey: id, transfer: { to: "recipient", lamports: 1000 } }
}

async function fixture(t, handle) {
  const server = http.createServer(async (req, res) => {
    let bytes = ""
    for await (const chunk of req) bytes += chunk
    const { idempotencyKey: transactionId, chainId, transactionIds } = JSON.parse(bytes)
    const family = typeof chainId === "number" ? "evm" : "solana"
    assert.equal(req.method, "POST")
    assert.equal(req.headers["x-engine-signing-token"], "test-token")
    if (transactionIds) {
      assert.equal(req.url, "/v1/pools/demo/statuses")
      return handle(res, bytes)
    }
    assert.equal(req.url, `/v1/pools/demo/${family}`)
    const result = { transactionId, pool: "demo", signerAddress: family === "evm" ? evmSender : solSender,
      chainId: family === "evm" ? "evm:" + chainId : chainId }
    await handle(res, bytes, result)
  })
  server.listen(0, "127.0.0.1")
  await once(server, "listening")
  t.after(() => new Promise(resolve => server.close(resolve)))
  return { origin: `http://127.0.0.1:${server.address().port}`, pool: "demo", token: "test-token" }
}

test("bounds parallelism, preserves input order and snapshots the outbox before sending", { timeout: 10_000 }, async t => {
  const firstWave = Promise.withResolvers()
  let live = 0, peak = 0
  const rows = Array.from({ length: 13 }, (_, i) => row(String(i), i % 2 ? 31337 : "solana:devnet"))
  const original = structuredClone(rows)
  const config = await fixture(t, async (res, body, result) => {
    peak = Math.max(peak, ++live)
    if (result.transactionId === "0") rows[11].transaction.value = "0xff"
    assert.equal(body, JSON.stringify(original[result.transactionId]))
    if (live === 3) firstWave.resolve()
    await firstWave.promise
    --live
    res.writeHead(202).end(JSON.stringify({ result }))
  })
  const replies = await submitPool({ ...config, concurrency: 3 }, rows)
  assert.equal(peak, 3)
  assert.deepEqual(replies.map(x => x.assignment.transactionId), original.map(x => x.idempotencyKey))
})

test("keeps the same payload on lost or partial replies, overload and transient errors", async t => {
  const attempts = new Map()
  const config = await fixture(t, (res, body, result) => {
    const id = result.transactionId
    if (!attempts.has(id)) {
      attempts.set(id, body)
      if (id === "lost") return res.destroy()
      if (id === "broken") return res.writeHead(202).end("{")
      if (id === "overloaded") return res.writeHead(429, { "Retry-After": "0" }).end("{}")
      return res.writeHead(503).end('{"error":{"details":{"type":"ADMISSION_PENDING"}}}')
    }
    assert.equal(body, attempts.get(id))
    res.writeHead(202).end(JSON.stringify({ result }))
  })
  const rows = ["lost", "broken", "overloaded", "pending"].map(id => row(id))
  const outcomes = await submitPool(config, rows)
  assert.equal(attempts.size, 4)
  assert.ok(outcomes.every(x => x.assignment?.transactionId === x.id))
})

test("keeps uncertain rows separate and never follows a redirect with the signing token", async t => {
  const calls = []
  const config = await fixture(t, (res, _, result) => {
    const id = result.transactionId
    calls.push(id)
    switch (id) {
      case "redirect": return res.writeHead(307, { Location: "/somewhere" }).end()
      case "config": return res.writeHead(500).end('{"error":{"details":{"type":"RPC_CONFIG_ERROR"}}}')
      case "busy": return res.writeHead(429, { "Retry-After": "600" }).end()
      case "edge": return res.writeHead(429, { "Retry-After": "10" }).end()
      case "conflict": return res.writeHead(400).end()
      case "retry": return res.writeHead(502).end()
      case "ok": break
      default: result[id] = "wrong"
    }
    res.writeHead(202).end(JSON.stringify({ result }))
  })
  const ids = ["ok", "redirect", "config", "busy", "conflict", "transactionId", "chainId", "pool", "signerAddress", "retry", "edge"]
  const answers = await submitPool(config, ids.map(id => row(id)))
  assert.equal(answers[0].assignment.transactionId, "ok")
  assert.ok(answers.slice(1).every(x => x.assignment === null))
  assert.deepEqual(calls.sort(), [...ids, "retry", "retry", "retry"].sort())
  assert.equal(answers[2].type, "RPC_CONFIG_ERROR")
  assert.equal(answers[3].retryAfter, "600")
  // The server interval alone reaches the local limit. Jitter would exceed it.
  assert.equal(answers.at(-1).retryAfter, "10")
})

test("bad configuration, duplicate IDs and unsafe integers fail before any I/O", async t => {
  let calls = 0
  const config = await fixture(t, res => { calls++; res.writeHead(400).end() })
  for (const bad of [{ origin: "http://example.com" }, { origin: "https://user@host" },
    { origin: config.origin + "/path" }, { token: "" }, { token: "bad\nvalue" }, { pool: "../demo" }, { concurrency: 0 }]) {
    await assert.rejects(submitPool({ ...config, ...bad }, [row("one")]))
  }
  const unsafe = row("two", "solana:local")
  unsafe.transfer.lamports = 2 ** 53
  for (const invalid of [row("one"), row("noop"), row("bad/id"), row("two", "sol"), unsafe]) {
    await assert.rejects(submitPool(config, [row("one"), invalid]))
  }
  assert.deepEqual(await submitPool(config, []), [])
  assert.equal(calls, 0)
})

test("reads one complete snapshot, including repetitions and unknown IDs", async t => {
  const source = ["missing", "sol", "evm", "sol"]
  const config = await fixture(t, (res, body) => {
    assert.deepEqual(JSON.parse(body).transactionIds, ["missing", "sol", "evm", "sol"])
    const result = ["missing", "sol", "evm", "sol"].map(transactionId => transactionId === "missing" ? null :
      { transactionId, pool: "demo", signerAddress: transactionId === "evm" ? evmSender : solSender,
        state: "terminal", outcome: "success",
        ...(transactionId === "evm" ? {
          chainId: "evm:1", nonce: 0, transactionHash: "0x" + "ba".repeat(32), blockNumber: 12
        } : { chainId: "solana:local", signature: "a".repeat(88), slot: 43 }) })
    res.writeHead(200).end(JSON.stringify({ result }))
  })
  const pending = readPoolPage(config, source)
  source[0] = "changed"
  const response = await pending
  assert.deepEqual(response.map(row => row?.transactionId), [undefined, "sol", "evm", "sol"])
  assert.deepEqual(response[1], response[3])
})

test("rejects incomplete, mixed, unsafe, or redirected pages and surfaces backpressure", async t => {
  let calls = 0
  const config = await fixture(t, (res, body) => {
    calls++
    const [transactionId] = JSON.parse(body).transactionIds
    const row = { transactionId, pool: "demo", signerAddress: evmSender, state: "attempted",
      chainId: "evm:1", nonce: 0, transactionHash: "0x" + "ab".repeat(32) }
    switch (transactionId) {
      case "tooLarge": return res.writeHead(413).end("{}")
      case "redirect": return res.writeHead(307, { Location: "/somewhere" }).end()
      case "busy": return res.writeHead(429, { "Retry-After": "10" }).end("{}")
      case "short": return res.writeHead(200).end('{"result":[null]}')
      case "unsafe": row.nonce = 2 ** 53; break
      case "early": row.outcome = "success"; break
      case "incomplete": row.state = "terminal"; break
      case "badState": row.state = "confirmed"; break
      case "cross": row.pool = "wrong"; break
      case "wrong": row.transactionId = "different"; break
      case "reversed": return res.writeHead(200).end(JSON.stringify({ result: [null, row] }))
      default: assert.fail("Unexpected page request")
    }
    res.writeHead(200).end(JSON.stringify({ result: [row, null] }))
  })
  for (const bad of [[], ["ok", "noop"], ["ok", "bad/id"], new Array(1), new Array(33).fill("ok")]) {
    await assert.rejects(readPoolPage(config, bad))
  }
  assert.equal(calls, 0)
  for (const bad of ["short", "unsafe", "early", "incomplete", "badState", "cross", "wrong", "reversed"]) {
    await assert.rejects(readPoolPage(config, [bad, "missing"]))
  }
  await assert.rejects(readPoolPage(config, ["tooLarge"]), { status: 413 })
  await assert.rejects(readPoolPage(config, ["redirect"]), { status: 307 })
  await assert.rejects(readPoolPage(config, ["busy"]), { status: 429, retryAfter: "10" })
  assert.equal(calls, 11)
})

test("stops immediately on a recovery halt from either the gate or a route", async t => {
  const calls = []
  const config = await fixture(t, (res, _, result) => {
    calls.push(result.transactionId)
    const error = result.transactionId === "gate" ? "RECOVERY_REQUIRED" :
      { details: { type: "RECOVERY_REQUIRED" } }
    res.writeHead(503).end(JSON.stringify({ error }))
  })
  for (const id of ["gate", "route"]) {
    const outcomes = await submitPool({ ...config, concurrency: 1 }, [row(id), row("next")])
    assert.ok(outcomes.every(a => a.type === "RECOVERY_REQUIRED" && a.assignment === null))
    assert.equal(outcomes[0].skipped, undefined)
    assert.equal(outcomes[1].skipped, true)
  }
  assert.deepEqual(calls, ["gate", "route"])
})

test("requires consistent repeated positions in one snapshot", async t => {
  const config = await fixture(t, (res, body) => {
    const [transactionId] = JSON.parse(body).transactionIds
    const item = { transactionId, pool: "demo", signerAddress: evmSender, state: "admitted", chainId: "evm:1" }
    const result = [item, transactionId === "missing" ? null : { ...item, signerAddress: "0x" + "00".repeat(20) }]
    res.writeHead(200).end(JSON.stringify({ result }))
  })
  for (const id of ["missing", "different"]) {
    await assert.rejects(readPoolPage(config, [id, id]), /Inconsistent/)
  }
})

test("only reports settlement with evidence for the right family", async t => {
  const config = await fixture(t, (res, body) => {
    const [transactionId] = JSON.parse(body).transactionIds
    const item = { transactionId, pool: "demo", signerAddress: evmSender, state: "terminal",
      chainId: "evm:1", outcome: "reverted", transactionHash: "0x" + "ab".repeat(32), nonce: 0, blockNumber: 17 }
    switch (transactionId) {
      case "unknown": delete item.chainId; break
      case "wrongSender": item.signerAddress = solSender; break
      case "negativeDepth": item.depth = -1; break
      case "depth": item.depth = 0; break
      case "earlyDepth":
        item.state = "attempted"
        delete item.outcome
        delete item.blockNumber
        item.depth = 8
        break
      case "unsigned": delete item.transactionHash; break
      case "incomplete": delete item.blockNumber; break
      case "mixed": item.chainId = "solana:local"; break
      case "falseFailure": item.outcome = "preparationFailed"; break
      case "early": item.state = "attempted"; delete item.outcome; break
      case "invalid": item.nonce = -1; break
      case "sol": case "noSlot": case "solDepth": {
        item.signerAddress = solSender
        item.chainId = "solana:local"
        delete item.transactionHash
        delete item.nonce
        delete item.blockNumber
        item.signature = "a".repeat(88)
        if (transactionId !== "noSlot") item.slot = 41
        if (transactionId === "solDepth") item.depth = 2
        break
      }
    }
    res.writeHead(200).end(JSON.stringify({ result: [item] }))
  })
  for (const id of ["evm", "sol", "depth"]) {
    const [item] = await readPoolPage(config, [id])
    assert.equal(item.outcome, "reverted")
  }
  for (const id of ["unknown", "unsigned", "incomplete", "mixed", "falseFailure", "early", "invalid", "noSlot",
    "wrongSender", "negativeDepth", "solDepth", "earlyDepth"]) {
    await assert.rejects(readPoolPage(config, [id]), /Inconsistent/)
  }
})

test("a halt stops pending retries and new sends while preserving in-flight results", { timeout: 5000 }, async t => {
  const calls = []
  const started = Promise.withResolvers()
  const config = await fixture(t, async (res, _, result) => {
    calls.push(result.transactionId)
    if (calls.length === 3) started.resolve()
    await started.promise
    switch (result.transactionId) {
      case "retry": return res.writeHead(503, { "Retry-After": "8" }).end('{"error":"RECOVERY_BUSY"}')
      case "halt": return res.writeHead(503).end('{"error":"RECOVERY_REQUIRED"}')
      case "ok":
        await new Promise(resolve => setTimeout(resolve, 50))
        return res.writeHead(202).end(JSON.stringify({ result }))
      default: assert.fail("sent after halt")
    }
  })
  const rows = ["retry", "halt", "ok", "later", "last"].map(id => row(id))
  const results = await submitPool({ ...config, concurrency: 3 }, rows)
  assert.deepEqual(calls.sort(), ["halt", "ok", "retry"])
  assert.deepEqual(results.map(r => r.id), rows.map(r => r.idempotencyKey))
  assert.equal(results[0].type, "RECOVERY_BUSY")
  assert.equal(results[0].skipped, undefined)
  assert.equal(results[2].assignment.transactionId, "ok")
  assert.ok(results.slice(3).every(r => r.skipped && r.type === "RECOVERY_REQUIRED"))
})

test("surfaces machine errors and limits retries to transient responses", async t => {
  const calls = []
  const config = await fixture(t, (res, _, { transactionId: id }) => {
    calls.push(id)
    if (id === "network") return res.destroy()
    if (id === "config") return res.writeHead(503).end('{"error":"RPC_CONFIG_ERROR"}')
    if (id === "pending") return res.writeHead(503, { "Retry-After": "60" }).end('{"error":"RECOVERY_PENDING"}')
    res.writeHead(Number(id)).end('{"error":"server text with test-token"}')
  })
  const ids = ["500", "501", "network", "pending", "config"]
  const result = await submitPool(config, ids.map(id => row(id)))
  assert.deepEqual(calls.sort(), [...ids, "network", "network", "network"].sort())
  assert.ok(["UND_ERR_SOCKET", "ECONNRESET", "TypeError"].includes(result[2].diagnostic))
  assert.equal(result[3].type, "RECOVERY_PENDING")
  assert.equal(result[4].type, "RPC_CONFIG_ERROR")
  assert.ok(!JSON.stringify(result).includes("test-token"))
})

test("caps announced, chunked and decompressed response bytes on both paths", async t => {
  let calls = 0
  const config = await fixture(t, (res, bytes, result) => {
    calls++
    const id = result?.transactionId ?? JSON.parse(bytes).transactionIds[0]
    const body = JSON.stringify({ result: result ?? [null], padding: "x".repeat(1024 * 1024) })
    res.statusCode = result ? 202 : 200
    if (id === "chunked") {
      res.write(body.slice(0, 4096))
      res.end(body.slice(4096))
    } else if (id === "gzip") {
      res.setHeader("Content-Encoding", "gzip")
      res.end(gzipSync(body))
    } else {
      res.setHeader("Content-Length", Buffer.byteLength(body))
      res.end(body)
    }
  })
  const ids = ["announced", "chunked", "gzip"]
  for (const id of ids) await assert.rejects(readPoolPage(config, [id]), /exceeds 1 MiB/)
  const results = await submitPool(config, ids.map(id => row(id)))
  assert.ok(results.every(r => r.assignment === null && r.diagnostic === "RESPONSE_TOO_LARGE"))
  assert.equal(calls, 6)
})

test("refuses Node environment proxy mode before sending the token", async t => {
  const config = await fixture(t, () => assert.fail("sent via proxy"))
  for (const [key, value] of [["NODE_USE_ENV_PROXY", "1"], ["NODE_OPTIONS", "--use-env-proxy"]]) {
    const old = process.env[key]
    try {
      process.env[key] = value
      await assert.rejects(submitPool(config, [row("one")]), /proxies/)
      await assert.rejects(readPoolPage(config, ["one"]), /proxies/)
    } finally {
      if (old === undefined) delete process.env[key]
      else process.env[key] = old
    }
  }
})
