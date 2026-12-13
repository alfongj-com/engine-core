import assert from "node:assert/strict"
import http from "node:http"
import { once } from "node:events"
import { test } from "node:test"
import { readPoolPage, submitPool } from "./submit-pool.mjs"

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
    const result = { transactionId, pool: "demo", signerAddress: "assigned",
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
      case "halt": return res.writeHead(503).end('{"error":{"details":{"type":"RECOVERY_REQUIRED"}}}')
      case "busy": return res.writeHead(429, { "Retry-After": "600" }).end()
      case "edge": return res.writeHead(429, { "Retry-After": "10" }).end()
      case "conflict": return res.writeHead(400).end()
      case "retry": return res.writeHead(502).end()
      case "ok": break
      default: result[id] = "wrong"
    }
    res.writeHead(202).end(JSON.stringify({ result }))
  })
  const ids = ["ok", "redirect", "halt", "busy", "conflict", "transactionId", "chainId", "pool", "retry", "edge"]
  const answers = await submitPool(config, ids.map(id => row(id)))
  assert.equal(answers[0].assignment.transactionId, "ok")
  assert.ok(answers.slice(1).every(x => x.assignment === null))
  assert.deepEqual(calls.sort(), [...ids, "retry", "retry", "retry"].sort())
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
      { transactionId, pool: "demo", signerAddress: "pinned", state: "terminal", outcome: "success" })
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
    const row = { transactionId, pool: "demo", signerAddress: "pinned", state: "attempted" }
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
