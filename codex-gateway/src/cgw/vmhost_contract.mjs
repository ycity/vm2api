// Measures vm2api's Codex ABI 2 shared-kernel client & supervisor contract by running vm2api's
// own JS modules (`src/lib/transport/codex-kernel-client.mjs` & `codex-kernel-supervisor.mjs`).
//
//   node vmhost_contract.mjs [vm2api root] [--live <socketPath> --token <tokenPath>]
//
// Without --live: verifies vm2api's ABI 2 client requests, capability checks, error handling,
// generation CAS, and responses streaming against a tiny local HTTP-over-UDS probe server.
// With --live: runs real vm2api ABI 2 calls against a live codex-gateway socket (health, describe,
// reconcile, upsert, credential import, ops/usage, ops/models, streaming + non-streaming responses,
// interrupt, delete) and reports the measured facts as JSON.
const fs = await import('node:fs')
const http = await import('node:http')
const os = await import('node:os')
const path = await import('node:path')
const url = await import('node:url')

const args = process.argv.slice(2)
const option = (name) => {
  const idx = args.indexOf(name)
  return idx < 0 ? null : args[idx + 1] || null
}
const named = [option('--live'), option('--token'), option('--ref')]
const root = path.resolve(args.find((v) => !v.startsWith('--') && !named.includes(v)) || '/opt/vm2api')
const load = (rel) => {
  for (const candidate of [path.join(root, rel), path.join(root, 'legacy/node', rel)]) {
    if (fs.existsSync(candidate)) return import(url.pathToFileURL(candidate).href)
  }
  return import(url.pathToFileURL(path.join(root, rel)).href)
}

const client = await load('src/lib/transport/codex-kernel-client.mjs')
const supervisor = await load('src/lib/transport/codex-kernel-supervisor.mjs')

const facts = { paths: {}, probe: {}, live: null }
const samplePaths = supervisor.sharedCodexKernelPaths({ projectRoot: '/opt/vm2api' })
facts.paths = {
  socket: samplePaths.socketPath,
  token: samplePaths.tokenPath,
  config: samplePaths.configPath,
  binStamp: samplePaths.binStampPath,
}

// ---- Offline contract check against a local mock UDS server ----
{
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'cgw-contract-'))
  const sock = path.join(dir, 'codex-shared-kernel.sock')
  const tok = 'a'.repeat(48)
  const tokPath = path.join(dir, 'codex-shared-kernel.token')
  fs.writeFileSync(tokPath, tok + '\n', { mode: 0o600 })

  const seen = []
  let registryState = 'empty'
  const accounts = new Map()

  const server = http.createServer((req, res) => {
    const chunks = []
    req.on('data', (c) => chunks.push(c))
    req.on('end', () => {
      const raw = Buffer.concat(chunks).toString('utf8')
      let body = null
      try { body = raw ? JSON.parse(raw) : null } catch {}
      seen.push({ method: req.method, url: req.url, token: req.headers['x-kin-internal-token'] || '' })
      if (req.headers['x-kin-internal-token'] !== tok) {
        res.writeHead(401, { 'content-type': 'application/json' })
        return res.end(JSON.stringify({ error: { code: 'unauthorized', message: 'bad token' } }))
      }
      if (req.method === 'GET' && req.url === '/internal/health') {
        res.writeHead(200, { 'content-type': 'application/json' })
        return res.end(JSON.stringify({
          ok: true, engine: 'codex', abi: 2, registry_state: registryState,
          accounts: accounts.size, capabilities: ['multi_account', 'responses'],
        }))
      }
      if (req.method === 'GET' && req.url === '/internal/v1/describe') {
        res.writeHead(200, { 'content-type': 'application/json' })
        return res.end(JSON.stringify({ ok: true, abi: 2, capabilities: ['multi_account', 'responses'] }))
      }
      if (req.method === 'POST' && req.url === '/internal/v1/accounts/reconcile') {
        registryState = 'ready'
        accounts.clear()
        for (const a of (body?.accounts || [])) accounts.set(a.ref, { ...a, credential_generation: null })
        res.writeHead(200, { 'content-type': 'application/json' })
        return res.end(JSON.stringify({ ok: true, registry_state: 'ready', registry_revision: '1', accounts: accounts.size }))
      }
      if (req.method === 'GET' && req.url === '/internal/v1/accounts') {
        res.writeHead(200, { 'content-type': 'application/json' })
        return res.end(JSON.stringify({
          ok: true, registry_state: registryState, registry_revision: '1',
          accounts: [...accounts.values()].map((a) => ({ ref: a.ref, env_generation: a.env_generation, credential_generation: a.credential_generation })),
        }))
      }
      if (req.method === 'GET' && req.url === '/internal/v1/accounts/slot-1/health') {
        const a = accounts.get('slot-1')
        res.writeHead(200, { 'content-type': 'application/json' })
        return res.end(JSON.stringify({ ok: false, ref: 'slot-1', env_generation: a.env_generation, credential_generation: a.credential_generation, credential: 'missing' }))
      }
      if (req.method === 'PUT' && req.url === '/internal/v1/accounts/slot-1/credential') {
        const a = accounts.get('slot-1')
        a.credential_generation = (a.credential_generation || 0) + 1
        res.writeHead(200, { 'content-type': 'application/json' })
        return res.end(JSON.stringify({ ok: true, ref: 'slot-1', env_generation: a.env_generation, credential_generation: a.credential_generation }))
      }
      if (req.method === 'POST' && req.url === '/internal/v1/codex/responses') {
        res.writeHead(200, { 'content-type': 'text/event-stream', 'x-kin-upstream-sent': '1' })
        const resp = { id: 'resp_probe', object: 'response', status: 'completed', model: body?.body?.model || 'gpt-5', output: [{ id: 'msg_1', type: 'message', role: 'assistant', status: 'completed', content: [{ type: 'output_text', text: 'ok', annotations: [] }] }], usage: { input_tokens: 10, input_tokens_details: { cached_tokens: 0 }, output_tokens: 2, output_tokens_details: { reasoning_tokens: 0 }, total_tokens: 12 } }
        res.write(`event: response.created\ndata: ${JSON.stringify({ type: 'response.created', response: { ...resp, status: 'in_progress', output: [] } })}\n\n`)
        res.write(`event: response.output_text.delta\ndata: ${JSON.stringify({ type: 'response.output_text.delta', delta: 'ok' })}\n\n`)
        res.write(`event: response.completed\ndata: ${JSON.stringify({ type: 'response.completed', response: resp })}\n\n`)
        return res.end()
      }
      res.writeHead(404, { 'content-type': 'application/json' })
      res.end(JSON.stringify({ error: { code: 'not_found', message: req.url } }))
    })
  })
  await new Promise((resolve) => server.listen(sock, resolve))

  const target = { mode: 'shared', socketPath: sock, tokenPath: tokPath, token: tok }
  const h = await client.healthCodexKernel(target)
  const d = await client.describeCodexKernel(target)
  const rec = await client.reconcileCodexAccounts(target, { accounts: [{ ref: 'slot-1', env_generation: 1, enabled: true, proxy_url: '', proxy_required: false }] })
  const listed = await client.listSharedCodexAccounts(target)
  const imp = await client.importCodexAccountCredential(target, 'slot-1', { env_generation: 1, credential: { access_token: 'at', refresh_token: 'rt' } })
  const streamLines = []
  const streamed = await client.streamCodexKernel({
    mode: 'shared',
    socketPath: sock,
    tokenPath: tokPath,
    token: tok,
    accountRef: 'slot-1',
    envGeneration: 1,
    requestId: 'req_probe_1',
    envelope: { body: { model: 'gpt-5', input: 'hi', stream: true }, stream: true },
    onEvent: (line) => streamLines.push(line),
  })

  facts.probe = {
    healthOk: h.ok === true && h.abi === 2,
    describeAbi2: client.kernelSupportsSharedAbi2(d) === true,
    reconcileOk: rec.ok === true && rec.registry_state === 'ready',
    listedCount: Array.isArray(listed.accounts) ? listed.accounts.length : -1,
    importOk: imp.ok === true && imp.credential_generation === 1,
    streamOk: streamed.ok === true && streamed.upstreamSent === '1' && streamLines.join('\n').includes('response.completed'),
    tokenHeaderSent: seen.every((r) => r.token === tok),
  }

  await new Promise((resolve) => server.close(resolve))
  fs.rmSync(dir, { recursive: true, force: true })
}

// ---- Optional live check against a running codex-gateway ----
const liveSock = option('--live')
if (liveSock) {
  const tokenPath = option('--token') || path.join(path.dirname(liveSock), 'codex-shared-kernel.token')
  const ref = option('--ref') || 'gpt-contract-1'
  const target = { mode: 'shared', socketPath: liveSock, tokenPath }
  const health = await client.healthCodexKernel(target, { timeoutMs: 5000 })
  const describe = await client.describeCodexKernel(target, { timeoutMs: 5000 })
  const rec = await client.reconcileCodexAccounts(target, {
    accounts: [{ ref, env_generation: 1, enabled: true, proxy_url: '', proxy_required: false, max_concurrency: 2 }],
  })
  const h1 = await client.getSharedCodexAccountHealth(target, ref)
  const imp = await client.importCodexAccountCredential(target, ref, {
    env_generation: 1,
    credential: { access_token: 'fake-access-token', refresh_token: 'fake-refresh-token' },
  })
  const h2 = await client.getSharedCodexAccountHealth(target, ref)
  const usageOp = await client.callCodexAccountOp(target, ref, 'usage', null, { env_generation: 1 })
  const modelsOp = await client.callCodexAccountOp(target, ref, 'models', null, { env_generation: 1 })
  const sseLines = []
  const streamRes = await client.streamCodexKernel({
    mode: 'shared',
    socketPath: liveSock,
    tokenPath,
    accountRef: ref,
    envGeneration: 1,
    requestId: 'req_live_1',
    envelope: {
      body: {
        model: 'gpt-5.4',
        stream: true,
        input: [{ type: 'message', role: 'user', content: 'Say hello.' }],
      },
      stream: true,
    },
    onEvent: (line) => sseLines.push(line),
  })
  const genMismatch = await client.callCodexAccountOp(target, ref, 'models', null, { env_generation: 999 })
  const del = await client.deleteCodexAccount(target, ref, { env_generation: 1, force: true })

  facts.live = {
    healthOk: health.ok === true && health.abi === 2,
    describeAbi2: client.kernelSupportsSharedAbi2(describe) === true,
    reconcileOk: rec.ok === true && rec.registry_state === 'ready',
    initialCredNull: h1.status === 200 && h1.credential_generation === null,
    importOk: imp.ok === true && imp.credential_generation === 1,
    postImportCredOk: h2.status === 200 && h2.credential_generation === 1 && h2.credential === 'ok',
    usageOk: usageOp.ok === true && Boolean(usageOp.body?.rate_limit?.primary_window),
    modelsOk: modelsOp.ok === true && Array.isArray(modelsOp.body?.models) && modelsOp.body.models.length > 0,
    streamOk: streamRes.ok === true && streamRes.upstreamSent === '1' && sseLines.join('\n').includes('response.completed'),
    genMismatchSafe: genMismatch.ok === false && genMismatch.status === 409 && genMismatch.code === 'account_generation_mismatch' && genMismatch.upstreamSent === '0',
    deleteOk: del.ok === true,
  }
}

console.log(JSON.stringify(facts, null, 2))
