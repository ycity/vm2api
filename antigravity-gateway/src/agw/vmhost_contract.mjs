// What vm2api does on the Gemini host socket and on the direct turn socket, measured by running its own
// client code. Prints one JSON object.
//
//   node vmhost_contract.mjs [vm2api root] [--live <control socket>] [--scenario text | tools | partial]
//
// Without --live everything is measured against a small server started here. The gateway that answers
// vm2api as its Gemini host depends on every fact of that part; `agw vm2api check` compares them with
// what the gateway expects, and vm2api's own tests do the same on its sources, so that an upgrade which
// changes the way vm2api talks is noticed before a request fails.
//
// With --live the server is a gateway answering on <control socket>, and the turns are real ones (for the
// gateway's tests, which run it against stand-in environments): vm2api's client code opens them and,
// where the scheduler's own stream consumer can be loaded, that consumer reads them back. `--scenario`
// says what the environment answers: text, a tool call, or text followed by a failure.
//
// Nothing here talks to a real control plane or account.
const http = await import('node:http')
const fs = await import('node:fs')
const os = await import('node:os')
const path = await import('node:path')
const url = await import('node:url')

const args = process.argv.slice(2)
const option = (name) => { const at = args.indexOf(name); return at < 0 ? null : args[at + 1] || null }
const named = [option('--live'), option('--scenario')]
const root = path.resolve(args.find((value) => !value.startsWith('--') && !named.includes(value)) || '/opt/vm2api')
const resolveGemini = (name) => {
  for (const dir of ['src/lib/gemini', 'legacy/node/src/lib/gemini']) {
    const candidate = path.join(root, dir, name)
    if (fs.existsSync(candidate)) return candidate
  }
  return path.join(root, 'src/lib/gemini', name)
}
const load = (name) => import(url.pathToFileURL(resolveGemini(name)).href)
const host = await load('host-client.mjs')
const direct = await load('direct-client.mjs')

const parse = (text) => { try { return JSON.parse(text) } catch { return null } }
const settled = async (work) => { try { return { value: await work() } } catch (error) { return { error } } }
const sorted = (value) => JSON.stringify(value, (_key, item) => item && typeof item === 'object' && !Array.isArray(item)
  ? Object.keys(item).sort().reduce((made, key) => { made[key] = item[key]; return made }, {}) : item)
const facts = { host: {}, target: {}, wires: {}, fallback: {}, cancel: {}, errors: {} }
// As the scheduler sends a turn: its policy always, a provider result for the two OpenAI wires.
const policy = { queue_wait_ms: 120000, first_byte_timeout_ms: 90000, stream_idle_timeout_ms: 180000 }
const openWires = (wire) => wire === 'openai-chat' || wire === 'openai-responses'

// ---- measured against a server started here -----------------------------------------------------------------------

if (!option('--live')) {
  const directory = fs.mkdtempSync(path.join(os.tmpdir(), 'agw-contract-'))
  const socketPath = path.join(directory, 'control.sock')
  const seen = []
  let replies = []
  // What is answered from now on: one [status, content type, payload] per request, in the order they arrive.
  const server = http.createServer((request, response) => {
    let body = ''
    request.setEncoding('utf8')
    request.on('data', (chunk) => { body += chunk })
    request.on('end', () => {
      seen.push({ method: request.method, url: request.url, type: String(request.headers['content-type'] || ''),
        wire: String(request.headers['x-craggemini-wire-protocol'] || ''), token: String(request.headers['x-kin-internal-token'] || ''),
        provider: request.headers['x-craggemini-provider-result'] === '1', ephemeral: request.headers['x-craggemini-session-ephemeral'] === '1',
        host: String(request.headers.host || ''), body })
      const [status, type, payload] = replies.shift() || [500, 'application/json', {}]
      response.writeHead(status, { 'content-type': type })
      // A stream stays open, as a real one would; the caller ends it.
      if (type !== 'text/event-stream') response.end(JSON.stringify(payload))
      else response.flushHeaders()
    })
  })
  await new Promise((resolve) => server.listen(socketPath, resolve))
  const last = () => seen[seen.length - 1] || {}

  // The host operations: how they are sent, and how a refusal comes back.
  facts.host.socket = host.DEFAULT_GEMINI_HOST_SOCKET
  replies = [[200, 'application/json', { environments: [], payload_state: 'installed' }]]
  const listed = await settled(() => host.callGeminiHostOp('list', { marker: 1 }, { socketPath, timeoutMs: 5000 }))
  if (listed.error) console.error('the host client would not reach the probe:', listed.error.code, listed.error.message, socketPath)
  facts.host.request = { method: last().method, url: last().url, type: String(last().type || '').split(';')[0], body: last().body }
  facts.host.answered = listed.value?.payload_state === 'installed'
  const refusals = [
    [429, { code: 'gemini_quota_exhausted', message: 'x' }], [404, {}], [401, {}], [403, {}], [409, {}], [504, {}], [503, {}],
    [400, { code: 'gemini_token_refresh_unsupported', message: 'x' }], [400, { code: 'Not_A_Code', message: 'x' }],
    [400, { code: 'gemini_invalid_request', message: 'x' }],
  ]
  for (const [status, payload] of refusals) {
    replies = [[status, 'application/json', payload]]
    const outcome = await settled(() => host.callGeminiHostOp('get', {}, { socketPath, timeoutMs: 5000 }))
    facts.host.refusals ??= {}
    facts.host.refusals[status + '|' + (payload.code || '-')] = outcome.error ? outcome.error.code : 'resolved'
  }
  // No host listening where the socket should be.
  const absent = await settled(() => host.callGeminiHostOp('list', {}, { socketPath: path.join(directory, 'nowhere.sock'), timeoutMs: 6000 }))
  facts.host.absent = absent.error?.code || 'resolved'

  // The direct turn: the target the control plane accepts, and what it sends for a turn.
  const identifier = 'gemini-' + 'a1b2c3d4'.repeat(3)
  const target = {
    direct: true,
    socket_path: socketPath,
    token: 't'.repeat(43),
    message_path: `/internal/${identifier}/messages`,
    cancel_path: `/internal/${identifier}/cancel`,
    protocol_capabilities: { internal_wire_protocols: ['anthropic', 'openai-chat', 'openai-responses', 'gemini', 'raw'] },
    ttl_ms: 110000,
    epoch: '',
  }
  const ask = { id: identifier, proxyId: 'px-1', proxyUrl: 'http://u:p@203.0.113.1:8080', proxySha256: 'd', model: 'gemini-4-neon' }
  const client = direct.createDirectCragClient({ callHost: async (operation) => { if (operation === 'infer-target') return target; throw new Error('unexpected ' + operation) } })
  const resolved = await client.resolveTarget(ask)
  facts.target = {
    kept: Boolean(resolved), ttl: resolved?.ttlMs, message: resolved?.messagePath, cancel: resolved?.cancelPath,
    wires: Object.fromEntries(['anthropic', 'openai-chat', 'openai-responses', 'gemini', 'raw']
      .map((name) => [name, direct.targetSupportsWireProtocol(resolved, name)])),
  }
  // Targets the control plane must not accept: a relative socket path, a short token, a path outside /internal/.
  for (const [name, broken] of [['relativeSocket', { socket_path: 'relative/control.sock' }], ['shortToken', { token: 'too-short' }],
    ['outsideInternal', { message_path: '/elsewhere/messages' }]]) {
    const other = direct.createDirectCragClient({ callHost: async () => ({ ...target, ...broken }) })
    facts.target[name + 'Kept'] = Boolean(await other.resolveTarget(ask))
    other.close()
  }
  // A target is asked for from the host again only once its time is up.
  let asked = 0
  let clock = 1000000
  const counting = direct.createDirectCragClient({ callHost: async () => { asked += 1; return target }, now: () => clock })
  await counting.resolveTarget(ask)
  clock += 100000
  await counting.resolveTarget(ask)
  clock += 11001
  await counting.resolveTarget(ask)
  facts.target.askedAgainAfterTtl = asked
  counting.close()
  // What an environment the host does not know does to the direct path: a 404 switches it off for every
  // environment for five minutes; any other status only fails that request. So the gateway answers 410.
  for (const [name, failure] of [['unknown', { status: 404, code: 'gemini_environment_not_found' }],
    ['gone', { status: 410, code: 'gemini_environment_gone' }]]) {
    let calls = 0
    const refusing = direct.createDirectCragClient({ callHost: async () => { calls += 1; throw failure } })
    const first = await refusing.resolveTarget({ ...ask, id: 'gemini-' + 'b'.repeat(24) })
    await refusing.resolveTarget({ ...ask, id: 'gemini-' + 'c'.repeat(24) })
    facts.target[name] = { refused: first === null, othersAsked: calls > 1, asked: calls }
    refusing.close()
  }

  const cases = {
    anthropic: { model: 'anti-claude-sonnet-5-5', body: { model: 'gemini-4-neon', max_tokens: 16, stream: false, system: 'be brief',
      messages: [{ role: 'user', content: 'hi' }], metadata: { user_id: 'u1' }, tools: [{ name: 'f', input_schema: { type: 'object' } }] } },
    'openai-chat': { model: 'gemini-4-neon', body: { model: 'anti-claude-sonnet-5-5', stream: true, messages: [{ role: 'user', content: 'hi' }],
      stream_options: { include_usage: true }, tools: [{ type: 'function', function: { name: 'f', parameters: { type: 'object' } } }] } },
    'openai-responses': { model: 'gemini-4-neon', body: { model: 'other', stream: false, input: 'hi', instructions: 'be brief',
      tools: [{ type: 'function', name: 'f', parameters: { type: 'object' } }] } },
    gemini: { model: 'gemini-4-neon', body: { contents: [{ role: 'user', parts: [{ text: 'hi' }] }], systemInstruction: { parts: [{ text: 'be brief' }] },
      tools: [{ functionDeclarations: [{ name: 'f', parameters: { type: 'object' } }] }, { googleSearch: {} }, { notAllowed: {} }],
      toolConfig: { functionCallingConfig: { mode: 'AUTO' } }, generationConfig: { maxOutputTokens: 16, thinkingConfig: { thinkingLevel: 'high' } } } },
  }
  cases.raw = { model: 'gemini-4-neon', body: { ...cases.gemini.body } }
  for (const [wire, example] of Object.entries(cases)) {
    replies = [[200, 'text/event-stream', null]]
    const outcome = await client.openDirectStream({ ...resolved, socketPath }, {
      model: example.model, requestId: 'req_1', bodyObj: example.body, wireProtocol: wire, timeoutMs: 5000,
      gatewayPolicy: policy, providerResult: openWires(wire),
    })
    outcome.res?.destroy()
    const request = last()
    const envelope = parse(request.body)
    facts.wires[wire] = {
      ok: outcome.ok === true, url: request.url, type: String(request.type || '').split(';')[0], wire: request.wire,
      tokenGiven: Boolean(request.token), host: request.host, providerHeader: request.provider, ephemeralHeader: request.ephemeral,
      envelopeKeys: envelope ? Object.keys(envelope).sort() : null, stream: envelope?.stream, model: envelope?.body?.model,
      bodyKeys: envelope ? Object.keys(envelope.body).sort() : null, bodyStream: envelope?.body?.stream,
      tools: sorted(envelope?.body?.tools), generationConfig: sorted(envelope?.body?.generationConfig),
    }
  }

  // What makes the control plane try the host's `infer` instead of the direct path.
  for (const [name, status, payload, extra, again] of [
    ['unauthorized', 401, {}, {}, false], ['missing', 404, { code: 'gemini_environment_not_found' }, {}, false],
    ['notAStream', 200, {}, {}, false], ['compactMissing', 404, {}, { isResponsesCompact: true }, true]]) {
    replies = [[status, 'application/json', payload], ...(again ? [[200, 'text/event-stream', null]] : [])]
    const outcome = await client.openDirectStream({ ...resolved, socketPath }, {
      model: 'gemini-4-neon', requestId: 'req_2', wireProtocol: 'openai-chat', timeoutMs: 5000,
      bodyObj: { model: 'gemini-4-neon', messages: [{ role: 'user', content: 'hi' }] }, ...extra,
    })
    outcome.res?.destroy()
    // A compact endpoint that is missing is tried once more on the messages path.
    facts.fallback[name] = outcome.ok ? (again ? last().url : 'ok') : outcome.fallback ? 'fallback' : outcome.error?.code || 'error'
  }

  replies = [[200, 'application/json', { ok: true, cancelled: true }]]
  facts.cancel = { ok: await client.cancelDirectTurn({ ...resolved, socketPath }, 'req_1') === true, url: last().url,
    tokenGiven: Boolean(last().token), body: last().body }
  client.close()
  server.close()
  fs.rmSync(directory, { recursive: true, force: true })
}

// How a refusal before a turn has begun is understood, by status and by code: what the gateway answers
// decides whether the control plane cools the environment down, tries another one, or blames the request.
// Each: status, code, retryable, failoverable, tripCircuit, localError.
const turnRefusals = [
  [429, { code: 'gemini_quota_exhausted', message: 'Individual quota reached on this account: x' }],
  [429, { code: 'gemini_quota_exhausted', message: 'x' }], [503, { code: 'gemini_operation_busy', message: 'x' }],
  [503, { code: 'native_unavailable', message: 'x' }], [503, { code: 'gemini_oauth_required', message: 'x' }],
  [403, { code: 'gemini_account_ineligible', message: 'x' }], [403, { code: 'gemini_account_verification_required', message: 'x' }],
  [403, { code: 'gemini_account_suspended', message: 'x' }], [403, { code: 'gemini_location_unsupported', message: 'x' }],
  [403, { code: 'gemini_client_unsupported', message: 'x' }], [504, { code: 'gemini_inference_timeout', message: 'x' }],
  [400, { code: 'invalid_model', message: 'x' }], [400, { code: 'context_length_exceeded', message: 'x' }],
  [400, { code: 'invalid_request', message: 'x' }], [502, { code: 'gemini_inference_failed', message: 'x' }],
  [499, { code: 'gemini_inference_cancelled', message: 'x' }],
]
for (const [status, payload] of turnRefusals) {
  const error = direct.mapCragWorkerError(status, payload)
  const kind = /Individual quota/.test(payload.message) ? 'individual' : 'plain'
  facts.errors[status + '|' + payload.code + '|' + kind] = [error.status, error.code, error.retryable ?? null, error.failoverable ?? null,
    error.tripCircuit ?? null, error.localError === true]
}

// ---- measured against a gateway -----------------------------------------------------------------------------------

const live = option('--live')
if (live) {
  const section = facts.live = { consumer: 'unavailable' }
  let consumer = null
  try {
    const scheduler = await import(url.pathToFileURL(resolveGemini('scheduler.mjs')).href)
    consumer = scheduler.consumePassthroughStreamResponse && scheduler.nativeToolContract
      ? { consumePassthroughStreamResponse: scheduler.consumePassthroughStreamResponse, nativeToolContract: scheduler.nativeToolContract }
      : null
    section.consumer = consumer ? 'ok' : 'not exported by this vm2api'
  } catch (error) {
    section.consumer = 'not loadable: ' + String(error.code || error.message).slice(0, 80)
  }
  const listed = await host.callGeminiHostOp('list', {}, { socketPath: live, timeoutMs: 10000 })
  const env = (listed.environments || []).find((item) => item.auth_state === 'authorized' && item.runtime_ready &&
    Array.isArray(item.models) && item.models.length)
  if (!env) {
    section.error = 'no environment is authorized, ready and knows its models'
  } else {
    const model = env.models.find((name) => name.startsWith('gemini-')) || env.models[0]
    section.model = model
    const client = direct.createDirectCragClient({ callHost: (operation, payload, options) =>
      host.callGeminiHostOp(operation, payload, { ...options, socketPath: live }) })
    // No proxy is sent: the environment stays on the one it has.
    const target = await client.resolveTarget({ id: env.id, proxyId: env.proxy_id, model })
    section.target = Boolean(target)
    const tools = option('--scenario') === 'tools'
    const question = 'Say hello.'
    const weather = { name: 'get_weather', parameters: { type: 'object', properties: { city: { type: 'string' } } } }
    const bodies = {
      anthropic: { model, max_tokens: 64, stream: true, messages: [{ role: 'user', content: question }],
        ...(tools ? { tools: [{ name: weather.name, input_schema: weather.parameters }] } : {}) },
      'openai-chat': { model, stream: true, messages: [{ role: 'user', content: question }],
        ...(tools ? { tools: [{ type: 'function', function: weather }] } : {}) },
      'openai-responses': { model, stream: true, input: question,
        ...(tools ? { tools: [{ type: 'function', ...weather }] } : {}) },
      gemini: { model, contents: [{ role: 'user', parts: [{ text: question }] }],
        ...(tools ? { tools: [{ functionDeclarations: [weather] }] } : {}) },
    }
    bodies.raw = { ...bodies.gemini }
    let number = 0
    const open = async (wire) => client.openDirectStream(target, {
      model, requestId: 'contract_' + (++number), bodyObj: bodies[wire], wireProtocol: wire, timeoutMs: 120000,
      gatewayPolicy: policy, providerResult: openWires(wire),
    })
    // What each wire protocol needs to say the turn is over, as the scheduler's consumer requires it.
    const endings = {
      anthropic: (frames) => frames.some((frame) => frame.event === 'message_start') &&
        frames.some((frame) => frame.event === 'message_delta' && parse(frame.data)?.delta?.stop_reason) &&
        frames[frames.length - 1]?.event === 'message_stop',
      'openai-chat': (frames) => frames.some((frame) => frame.data !== '[DONE]' && parse(frame.data)?.choices?.[0]?.finish_reason) &&
        frames[frames.length - 1]?.data === '[DONE]',
      'openai-responses': (frames) => frames[frames.length - 1]?.event === 'response.completed' &&
        parse(frames[frames.length - 1]?.data)?.response?.status === 'completed',
      gemini: (frames) => parse(frames[frames.length - 1]?.data)?.candidates?.[0]?.finishReason === 'STOP',
    }
    endings.raw = endings.gemini
    const framesOf = (text) => text.split(/\r?\n\r?\n/).filter((block) => block.trim()).map((block) => {
      const lines = block.split(/\r?\n/)
      return { event: (lines.find((line) => line.startsWith('event:')) || '').slice(6).trim(),
        data: (lines.filter((line) => line.startsWith('data:')).map((line) => line.slice(5).trim()) || []).join('\n') }
    }).filter((frame) => frame.data)
    for (const wire of Object.keys(bodies)) {
      const fact = section[wire] = { failure: null }
      const first = await open(wire)
      fact.opened = first.ok === true
      if (!first.ok) {
        fact.failure = [first.error?.status ?? null, first.error?.code ?? null]
        continue
      }
      const chunks = []
      for await (const chunk of first.res) chunks.push(chunk)
      const frames = framesOf(Buffer.concat(chunks).toString('utf8'))
      fact.frames = frames.length
      fact.framesAreJson = frames.every((frame) => frame.data === '[DONE]' || parse(frame.data) !== null)
      fact.ended = endings[wire](frames)
      if (!consumer) continue
      // The same turn again, read by vm2api's own consumer of these streams.
      const second = await open(wire)
      if (!second.ok) {
        fact.consumed = false
        fact.failure = [second.error?.status ?? null, second.error?.code ?? null]
        continue
      }
      try {
        const collected = await consumer.consumePassthroughStreamResponse(second.res, {
          wireProtocol: wire, toolContract: consumer.nativeToolContract(bodies[wire], wire), model, wantStream: true,
        })
        fact.consumed = true
        fact.text = collected.text
        fact.finish = collected.stopReason
        fact.toolCalls = (collected.toolCalls || []).map((call) => [call.name, sorted(call.args)])
        fact.usageInput = collected.usage?.input_tokens ?? null
      } catch (error) {
        fact.consumed = false
        fact.failure = [error.status ?? null, error.code ?? null]
      }
    }
    client.close()
  }
}

process.stdout.write(JSON.stringify(facts, null, 1) + '\n')
