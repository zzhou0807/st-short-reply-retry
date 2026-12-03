import test from 'node:test';
import assert from 'node:assert/strict';
import { countBody, MAX_RETRIES, retryDelay, waitForRetry } from './retry-core.mjs';
import { createIntegration, GENERATE_PATH } from './integration.mjs';
import { inspectWire } from './buffered-response.mjs';

const long = '字'.repeat(100);
const finalText = '验'.repeat(100);
const tick = () => new Promise(resolve => setImmediate(resolve));
const frame = data => 'data: ' + (typeof data === 'string' ? data : JSON.stringify(data)) + '\n\n';
const delta = content => frame({ choices: [{ index: 0, delta: { content } }] });
const stopFrame = frame({ choices: [{ finish_reason: 'stop' }] });
const complete = content => delta(content) + stopFrame + frame('[DONE]');
const sse = wire => new Response(wire, { headers: { 'Content-Type': 'text/event-stream' } });
const json = (body, status = 200) => Response.json(body, { status });
const normalJson = content => json({ choices: [{ message: { content }, finish_reason: 'stop' }] });

function fixture({ outcomes = [], wait, source = 'custom', stream = true, enabled = true } = {}) {
    const settings = { enabled, models: ['legacy-model', 'second-model'] };
    const ctx = {
        chat: [{ is_user: true, mes: '一条用户消息' }],
        chatId: 'chat-1', characterId: '0', mainApi: 'openai', onlineStatus: 'connected',
        powerUserSettings: {},
        chatCompletionSettings: { chat_completion_source: source, custom_url: 'local' },
        getChatCompletionModel: () => 'legacy-model',
    };
    const calls = [];
    const stages = [];
    const native = new AbortController();
    const extension = createIntegration({
        getContext: () => ctx, read: () => settings,
        nativeFetch(input, init) {
            const outcome = outcomes[calls.length] ?? (() => sse(complete('后端的短回复')));
            calls.push({ input, init });
            return Promise.resolve().then(() => outcome(input, init));
        },
        report: (...args) => stages.push(args),
        wait: wait ?? (async () => {}),
    });
    function body(extra) {
        return { type: 'normal', stream, model: ctx.getChatCompletionModel(), messages: [{ role: 'user', content: 'one prompt' }],
            chat_completion_source: source, ...extra };
    }
    function send(data, { input = GENERATE_PATH, method = 'POST' } = {}) {
        return extension.fetch(input, { method, signal: native.signal, body: JSON.stringify(data), headers: { 'Content-Type': 'application/json' } });
    }
    function begin(extra) {
        const data = body(extra);
        extension.start(data.type, {}, false);
        extension.request(data);
        return send(data);
    }
    return { extension, ctx, settings, begin, send, body, calls, stages, native };
}

function assertOriginalRequestReused(f, expectedCalls) {
    assert.equal(f.calls.length, expectedCalls);
    const first = f.calls[0];
    for (const call of f.calls.slice(1)) {
        assert.equal(call.input, first.input);
        assert.equal(call.init.method, first.init.method);
        assert.deepEqual(call.init.headers, first.init.headers);
        assert.equal(call.init.body, first.init.body);
    }
}

test('counts Chinese words and graphemes without whitespace', () => {
    assert.equal(countBody(' 中文\n\u200b 👨‍👩‍👧‍👦 e\u0301'), 4);
    assert.equal(countBody(long.slice(1)), 99);
    assert.equal(countBody(long), 100);
});

test('normal stream is replayed byte-for-byte in one original generation at 100 characters', async () => {
    const wire = complete(long);
    const f = fixture({ outcomes: [() => sse(wire)] });
    const result = await f.begin();
    assert.equal(await result.text(), wire);
    assert.equal(f.calls.length, 1);
    assert.equal(f.ctx.chat.length, 1);
    assert.deepEqual(f.stages.at(-1), ['success', 0, 100]);
});

test('short and incomplete attempts stay hidden; host only receives the third response', async () => {
    let resume;
    const wait = () => new Promise(resolve => { resume = resolve; });
    const rejected = '一号短回复';
    const broken = '坏'.repeat(100);
    const success = complete(finalText);
    const f = fixture({ outcomes: [() => sse(complete(rejected)), () => sse(delta(broken)), () => sse(success)], wait });
    let delivered = null;
    const job = f.begin().then(async response => { delivered = await response.text(); });
    await tick();
    assert.equal(f.calls.length, 1);
    assert.equal(delivered, null);
    resume();
    await tick();
    assert.equal(f.calls.length, 2);
    assert.equal(delivered, null);
    resume();
    await job;
    assert.equal(f.calls.length, 3);
    assert.equal(delivered, success);
    assert.ok(!delivered.includes(rejected) && !delivered.includes(broken));
    assert.equal(f.ctx.chat.length, 1);
    assert.ok(f.calls.every(call => call.init.body === f.calls[0].init.body && call.input === GENERATE_PATH));
});

test('even a long stream is not released before it reaches completion', async () => {
    let source;
    const encoder = new TextEncoder();
    const f = fixture({ outcomes: [() => new Response(new ReadableStream({ start(c) { source = c; c.enqueue(encoder.encode(delta(long))); } }))] });
    let resolved = false;
    const job = f.begin().then(response => { resolved = true; return response.text(); });
    await tick();
    assert.equal(resolved, false);
    source.enqueue(encoder.encode(stopFrame + frame('[DONE]')));
    source.close();
    assert.equal(await job, complete(long));
});

test('stream body failure after 100 characters is retried, not shown', async () => {
    let n = 0;
    const broken = () => new Response(new ReadableStream({
        pull(controller) {
            if (++n === 1) controller.enqueue(new TextEncoder().encode(delta(long)));
            else controller.error(new Error('reset by peer'));
        },
    }));
    const f = fixture({ outcomes: [broken, () => sse(complete(finalText))] });
    assert.equal(await (await f.begin()).text(), complete(finalText));
    assert.equal(f.calls.length, 2);
});

test('zero-byte, connection error and do request failed all permit hidden retries', async () => {
    const f = fixture({ outcomes: [
        () => { throw new TypeError('Failed to fetch'); },
        () => sse(''),
        () => json({ error: { message: 'do request failed' } }, 502),
        () => sse(complete(finalText)),
    ] });
    assert.equal(await (await f.begin()).text(), complete(finalText));
    assert.equal(f.calls.length, 4);
});

test('persistent errors exhaust exactly 10 retries without leaking their text', async () => {
    const secret = 'permanent-upstream-secret';
    const outcomes = Array.from({ length: 1 + MAX_RETRIES },
        () => () => json({ error: { message: secret } }, 500));
    const f = fixture({ outcomes });
    const res = await f.begin();
    assert.equal(f.calls.length, 1 + MAX_RETRIES);
    assert.equal(res.status, 502);
    const error = (await res.json()).error.message;
    assert.match(error, /10/);
    assert.ok(!error.includes(secret));
    assert.equal(f.stages.at(-1)[0], 'limit');
    assert.equal(f.ctx.chat.length, 1);
    assertOriginalRequestReused(f, 1 + MAX_RETRIES);
});

test('non-streaming retries at 99 characters and accepts exactly 100', async () => {
    const ninetyNine = '短'.repeat(99);
    const f = fixture({ stream: false, outcomes: [() => normalJson(ninetyNine), () => normalJson(finalText)] });
    assert.equal((await (await f.begin()).json()).choices[0].message.content, finalText);
    assert.equal(f.calls.length, 2);
});

test('Gemini native stream recognizes finishReason and excludes thoughts', async () => {
    const part = (parts, finishReason) => frame({ candidates: [{ content: { parts }, finishReason }] });
    const good = part([{ text: finalText }]) + part([], 'STOP');
    const reasoningOnly = part([{ thought: true, text: long }]) + part([], 'STOP');
    const f = fixture({ source: 'makersuite', outcomes: [() => sse(reasoningOnly), () => sse(good)] });
    assert.equal(await (await f.begin()).text(), good);
    assert.equal(f.calls.length, 2);
});

test('Gemini non-streaming uses the native backend choices wrapper', async () => {
    const f = fixture({ source: 'makersuite', stream: false, outcomes: [
        () => json({ error: { message: 'Google AI Studio Candidate text empty' } }),
        () => json({ choices: [{ message: { content: long } }], responseContent: { parts: [{ text: long }] } }),
    ] });
    assert.equal((await (await f.begin()).json()).choices[0].message.content, long);
    assert.equal(f.calls.length, 2);
});

test('SSE understands CRLF, comment heartbeats, multi-line data and a normal finish reason without DONE', () => {
    const reply = ':heartbeat\r\ndata: {"choices": [\r\ndata: {"delta":{"content":"'+ long +'"},"finish_reason":"stop"}]}\r\n\r\n';
    assert.deepEqual(inspectWire(reply, { stream: true, source: 'custom' }), { reason: 'finished', count: 100 });
    assert.equal(inspectWire(reply.slice(0, -2), { stream: true, source: 'custom' }).reason, 'incomplete');
    assert.equal(inspectWire(delta(long), { stream: true, source: 'custom' }).reason, 'incomplete');
    assert.equal(inspectWire(delta(long) + frame('[DONE]'), { stream: true, source: 'custom' }).reason, 'incomplete');
    assert.equal(inspectWire('data: nope\n\n' + complete(long), { stream: true, source: 'custom' }).reason, 'incomplete');
});

test('a stream that reaches its token limit is not returned as complete', async () => {
    const capped = delta(long) + frame({ choices: [{ finish_reason: 'length' }] }) + frame('[DONE]');
    const f = fixture({ outcomes: [() => sse(capped), () => sse(complete(finalText))] });
    assert.equal(await (await f.begin()).text(), complete(finalText));
    assert.equal(f.calls.length, 2);
});

test('inline reasoning and separate reasoning do not meet the body threshold', () => {
    const wire = frame({ choices: [{ delta: { reasoning_content: long } }] }) + complete('<think>' + long + '</think>短');
    assert.deepEqual(inspectWire(wire, { stream: true, source: 'custom' }), { reason: 'finished', count: 1 });
});

for (const [name, failure, secret] of [
    ['HTTP 401', () => json({ error: { message: 'authentication-secret' } }, 401), 'authentication-secret'],
    ['HTTP 429', () => json({ error: { message: 'rate-limit-secret' } }, 429), 'rate-limit-secret'],
    ['structured error wrapped in HTTP 500', () => json({ error: { status: 'PERMISSION_DENIED', message: 'permission-secret' } }, 500), 'permission-secret'],
    ['safety finish', () => sse(delta(long + 'safety-secret') + frame({ choices: [{ finish_reason: 'content_filter' }] }) + frame('[DONE]')), 'safety-secret'],
    ['tool-result-shaped response', () => sse(frame({ choices: [{ delta: { tool_calls: [
        { id: 't', function: { name: 'secret_tool', arguments: '{"value":"tool-secret"}' } },
    ] } }] }) + frame({ choices: [{ finish_reason: 'tool_calls' }] }) + frame('[DONE]')), 'tool-secret'],
]) {
    test('retries ' + name + ' and exposes only the qualified success', async () => {
        const f = fixture({ outcomes: [failure, () => sse(complete(finalText))] });
        const delivered = await (await f.begin()).text();
        assert.equal(delivered, complete(finalText));
        assertOriginalRequestReused(f, 2);
        assert.ok(!delivered.includes(secret));
    });
}

test('HTTP 200 unknown JSON and error:true bodies stay hidden until success', async () => {
    const f = fixture({ outcomes: [
        () => json({ unexpected: 'unknown-response-secret' }),
        () => json({ error: true, message: 'boolean-error-secret' }),
        () => sse(complete(finalText)),
    ] });
    const delivered = await (await f.begin()).text();
    assert.equal(delivered, complete(finalText));
    assertOriginalRequestReused(f, 3);
    assert.ok(!delivered.includes('unknown-response-secret'));
    assert.ok(!delivered.includes('boolean-error-secret'));
});

test('SSE machine-code errors stay hidden until a normal completed reply', async () => {
    const f = fixture({ outcomes: [
        () => sse(frame({ code: 'MACHINE_CODE_42', message: 'machine-code-secret' })),
        () => sse(complete(finalText)),
    ] });
    const delivered = await (await f.begin()).text();
    assert.equal(delivered, complete(finalText));
    assertOriginalRequestReused(f, 2);
    assert.ok(!delivered.includes('MACHINE_CODE_42'));
    assert.ok(!delivered.includes('machine-code-secret'));
});

test('the host abort signal cancels in-flight buffering without exposing unread content', async () => {
    let cancelled = false;
    const f = fixture({ outcomes: [() => new Response(new ReadableStream({ cancel() { cancelled = true; } }))] });
    const job = f.begin();
    await tick();
    f.native.abort();
    await assert.rejects(job, { name: 'AbortError' });
    assert.equal(cancelled, true);
    assert.equal(f.calls.length, 1);
});

for (const [name, change] of [
    ['explicit stop', f => f.extension.cancel()],
    ['switch chats', f => { f.ctx.chatId = 'chat-2'; }],
    ['switch to another allowed model', f => { f.ctx.getChatCompletionModel = () => 'second-model'; }],
    ['edit the user turn', f => { f.ctx.chat[0].mes = 'edited'; }],
    ['remove this model', f => { f.settings.models = ['second-model']; }],
]) {
    test('does not send another request after ' + name, async () => {
        let resume;
        const f = fixture({ wait: () => new Promise(resolve => { resume = resolve; }) });
        const job = f.begin();
        await tick();
        change(f);
        resume();
        await assert.rejects(job, { name: 'AbortError' });
        assert.equal(f.calls.length, 1);
    });
}

for (const [name, setup, extra] of [
    ['disabled', f => { f.settings.enabled = false; }],
    ['model outside the allowlist', f => { f.ctx.getChatCompletionModel = () => 'new-model'; }],
    ['group chat', f => { f.ctx.groupId = 'g'; }],
    ['native auto-swipe', f => { f.ctx.powerUserSettings.auto_swipe = true; }],
    ['native auto-continue', f => { f.ctx.powerUserSettings.auto_continue = { enabled: true, allow_chat_completions: true }; }],
    ['tool request', () => {}, { tools: [{ type: 'function' }] }],
    ['structured request', () => {}, { json_schema: {} }],
    ['web search', () => {}, { enable_web_search: true }],
    ['second swipe', () => {}, { n: 2 }],
    ['continue', () => {}, { type: 'continue' }],
    ['quiet request', () => {}, { type: 'quiet' }],
]) {
    test('does not intercept: ' + name, async () => {
        const f = fixture();
        setup(f);
        assert.match(await (await f.begin(extra)).text(), /后端的短回复/);
        assert.equal(f.calls.length, 1);
        assert.equal(f.stages.length, 0);
    });
}

for (const model of ['legacy-model', 'second-model']) {
    test('retries independently for allowlisted model ' + model, async () => {
        const f = fixture({ outcomes: [() => sse(complete('短')), () => sse(complete(finalText))] });
        f.ctx.getChatCompletionModel = () => model;
        assert.equal(await (await f.begin()).text(), complete(finalText));
        assertOriginalRequestReused(f, 2);
    });
}

test('quiet generation and unrelated requests do not consume the exact foreground ticket', async () => {
    const f = fixture({ outcomes: [() => sse(complete('未拦截')), () => sse(complete('不同路径')), () => sse(complete('不同载荷')), () => sse(complete(finalText))] });
    const intended = f.body();
    const quiet = f.body({ type: 'quiet', stream: false });
    f.extension.start('normal', {}, false);
    f.extension.start('quiet', {}, false);
    f.extension.request(quiet);
    assert.match(await (await f.send(quiet)).text(), /未拦截/);
    f.extension.request(intended);
    assert.match(await (await f.send(intended, { input: 'https://example.invalid/api/backends/chat-completions/generate' })).text(), /不同路径/);
    assert.match(await (await f.send({ ...intended, model: 'second-model' })).text(), /不同载荷/);
    assert.equal(await (await f.send(intended)).text(), complete(finalText));
    assert.deepEqual(f.stages.map(step => step[0]), ['reading', 'success']);
    assert.notEqual(f.calls[3].init.signal, f.native.signal);
});

test('backoff is bounded and wakeable by cancellation', async () => {
    assert.deepEqual([1, 2, 3, 4, 10].map(retryDelay), [1500, 3000, 6000, 6000, 6000]);
    const session = new AbortController();
    const delay = waitForRetry(6000, session.signal);
    session.abort();
    await delay;
});
