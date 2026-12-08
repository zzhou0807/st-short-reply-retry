import test from 'node:test';
import assert from 'node:assert/strict';
import { countBody, MAX_RETRIES, retryDelay, waitForRetry } from './retry-core.mjs';
import { createIntegration, GENERATE_PATH, installFetch } from './integration.mjs';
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

function fixture({ outcomes = [], wait, source = 'custom', stream = true, beforeInstall, useConsole = false } = {}) {
    const settings = { enabled: true, models: ['legacy-model', 'second-model'] };
    const ctx = {
        chat: [{ is_user: true, mes: '一条用户消息' }],
        chatId: 'chat-1', characterId: '0', mainApi: 'openai', onlineStatus: 'connected',
        powerUserSettings: {},
        chatCompletionSettings: { chat_completion_source: source, custom_url: 'local' },
        getChatCompletionModel: () => 'legacy-model',
    };
    const calls = [];
    const stages = [];
    const diagnostics = [];
    const native = new AbortController();
    const target = {
        fetch(input, init) {
            assert.equal(this, target);
            const outcome = outcomes[calls.length] ?? (() => sse(complete('后端的短回复')));
            calls.push({ input, init });
            return Promise.resolve().then(() => outcome(input, init));
        },
    };
    let extension;
    beforeInstall?.(target);
    installFetch(target, nativeFetch => {
        extension = createIntegration({
            getContext: () => ctx, read: () => settings, nativeFetch,
            report: (...args) => stages.push(args),
            debug: useConsole ? undefined : (...args) => diagnostics.push(args),
            wait: wait ?? (async () => {}),
        });
        return extension.fetch;
    });
    function body(extra) {
        return { type: 'normal', stream, model: ctx.getChatCompletionModel(), messages: [{ role: 'user', content: 'one prompt' }],
            chat_completion_source: source, ...extra };
    }
    function send(data, { input = GENERATE_PATH, method = 'POST' } = {}) {
        return target.fetch(input, { method, signal: native.signal, body: JSON.stringify(data), headers: { 'Content-Type': 'application/json' } });
    }
    function begin(extra, { options = {}, dryRun = false } = {}) {
        const data = body(extra);
        extension.start(data.type, options, dryRun);
        extension.request(data);
        return send(data);
    }
    return { extension, ctx, settings, begin, send, body, calls, stages, diagnostics, native, target };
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

async function assertSkipped(f, response, reason) {
    assert.match(await response.text(), /后端的短回复/);
    assert.equal(f.calls.length, 1);
    assert.equal(f.calls[0].init.signal, f.native.signal);
    assert.deepEqual(f.stages, reason ? [['skipped', 0, 0, reason]] : []);
}

function assistantAnchor() {
    return { is_user: false, mes: '当前候选', swipes: ['第一个候选', '当前候选'], swipe_id: 1 };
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
    const good = part([{ thought: true, text: long }, {}, { text: finalText.slice(0, 60) }, { text: finalText.slice(60) }])
        + frame({ candidates: [{ finish_reason: ' sToP ' }] });
    const reasoningOnly = part([{ thought: true, text: long }]) + part([], 'STOP');
    const f = fixture({ source: 'makersuite', outcomes: [() => sse(reasoningOnly), () => sse(good)] });
    assert.equal(await (await f.begin()).text(), good);
    assert.equal(f.calls.length, 2);
});

test('Gemini native stream rejects non-string text in a later visible part', () => {
    const wire = frame({ candidates: [{ content: { parts: [{ text: long }, { text: ['not text'] }] }, finishReason: 'STOP' }] });
    assert.deepEqual(inspectWire(wire, { stream: true, source: 'vertexai' }), { reason: 'unsupported', count: 0 });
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
    const reply = ':heartbeat\r\ndata: {"choices": [\r\ndata: {"delta":{"content":"' + long + '"},"finish_reason":"stop"}]}\r\n\r\n';
    assert.deepEqual(inspectWire(reply, { stream: true, source: 'custom' }), { reason: 'finished', count: 100 });
    assert.equal(inspectWire(reply.slice(0, -2), { stream: true, source: 'custom' }).reason, 'incomplete');
    assert.equal(inspectWire(delta(long), { stream: true, source: 'custom' }).reason, 'incomplete');
    assert.equal(inspectWire(delta(long) + frame('[DONE]'), { stream: true, source: 'custom' }).reason, 'incomplete');
    assert.equal(inspectWire('data: nope\n\n' + complete(long), { stream: true, source: 'custom' }).reason, 'incomplete');
});

for (const suffix of ['\n', '']) {
    test('replays a completed stream with [DONE] at EOF ' + (suffix ? 'with one newline' : 'without a newline'), async () => {
        const wire = delta(long) + stopFrame + 'data: [DONE]' + suffix;
        const f = fixture({ outcomes: [() => sse(wire)] });
        assert.equal(await (await f.begin()).text(), wire);
        assert.equal(f.calls.length, 1);
        assert.deepEqual(f.stages.at(-1), ['success', 0, 100]);
        assert.equal(inspectWire(delta(long) + 'data: [DONE]' + suffix, { stream: true, source: 'custom' }).reason, 'incomplete');
    });
}

test('SSE does not accept trailing JSON without a blank line, even after a stop frame', () => {
    for (const tail of ['data: {"choices":[', 'data: {"choices":[]}\n', stopFrame.trimEnd() + '\n']) {
        const prefix = delta(long) + stopFrame;
        assert.deepEqual(inspectWire(prefix + tail, { stream: true, source: 'custom' }), { reason: 'incomplete', count: 100 });
    }
    const incompleteStop = delta(long) + stopFrame.trimEnd() + '\ndata: [DONE]';
    assert.equal(inspectWire(incompleteStop, { stream: true, source: 'custom' }).reason, 'incomplete');
});

for (const [finish, reason] of [
    ['STOP', 'finished'], [' sToP ', 'finished'],
    ['MAX_TOKENS', 'incomplete'], [' MaX_ToKeNs ', 'incomplete'], ['LeNgTh', 'incomplete'],
    ['END_TURN', 'blocked'], ['Content_Filter', 'blocked'],
]) {
    test('Custom normalizes finish_reason ' + JSON.stringify(finish) + ' in SSE and JSON', () => {
        const stream = delta(long) + frame({ choices: [{ finish_reason: finish }] }) + frame('[DONE]');
        const body = JSON.stringify({ choices: [{ message: { content: long }, finish_reason: finish }] });
        assert.deepEqual(inspectWire(stream, { stream: true, source: 'custom' }), { reason, count: 100 });
        assert.deepEqual(inspectWire(body, { stream: false, source: 'custom' }), { reason, count: reason === 'finished' ? 100 : 0 });
    });
}

test('Custom counts empty finish_reason chunks and supports a camelCase final reason', () => {
    const start = frame({ choices: [{ delta: { content: long.slice(0, 60) }, finish_reason: '' }] });
    const end = frame({ choices: [{ delta: { content: long.slice(60) }, finishReason: 'STOP' }] });
    const options = { stream: true, source: 'custom' };
    assert.deepEqual(inspectWire(start + end, options), { reason: 'finished', count: 100 });
    assert.deepEqual(inspectWire(start + frame('[DONE]'), options), { reason: 'incomplete', count: 60 });
    for (const reasons of [{ finish_reason: '' }, { finish_reason: null, finishReason: 'STOP' }]) {
        const body = JSON.stringify({ choices: [{ message: { content: long }, ...reasons }] });
        assert.deepEqual(inspectWire(body, { stream: false, source: 'custom' }), { reason: 'finished', count: 100 });
    }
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

for (const [name, setup, extra, lifecycle] of [
    ['disabled', f => { f.settings.enabled = false; }],
    ['disabled with an unsupported type', f => { f.settings.enabled = false; }, { type: 'continue' }],
    ['disabled with an automatic trigger', f => { f.settings.enabled = false; }, {}, { options: { automatic_trigger: true } }],
    ['quiet', () => {}, { type: 'quiet' }],
]) {
    test('passes through silently: ' + name, async () => {
        const f = fixture();
        setup(f);
        await assertSkipped(f, await f.begin(extra, lifecycle));
        assert.deepEqual(f.diagnostics, []);
    });
}

test('a dry-run start is silent and cannot disturb a pending generation', async () => {
    const f = fixture({ outcomes: [() => sse(complete(finalText))] });
    const data = f.body();
    f.extension.start('swipe', { automatic_trigger: true }, true);
    assert.deepEqual(f.stages, []);
    assert.deepEqual(f.diagnostics, []);
    assert.equal(f.calls.length, 0);
    f.extension.start(data.type, {}, false);
    f.extension.request(data);
    f.extension.start(data.type, {}, true);
    assert.equal(await (await f.send(data)).text(), complete(finalText));
    assert.deepEqual(f.stages.map(stage => stage[0]), ['reading', 'success']);
    assert.deepEqual(f.diagnostics, []);
});

test('an automatic generation reports its skip and does not reuse older foreground state of the same type', async () => {
    const f = fixture();
    const data = f.body();
    f.extension.start('normal', {}, false);
    f.extension.request(data);
    await assertSkipped(f, await f.begin({}, { options: { automatic_trigger: true } }), 'automatic-trigger');
    assert.deepEqual(f.diagnostics, [['start-already-skipped']]);
});

test('disabling the extension after start keeps the request skip silent', async () => {
    const f = fixture();
    const data = f.body();
    f.extension.start('normal', {}, false);
    f.settings.enabled = false;
    f.extension.request(data);
    await assertSkipped(f, await f.send(data));
});

for (const [name, reason, setup] of [
    ['model outside the allowlist', 'model-not-allowed', f => { f.ctx.getChatCompletionModel = () => 'new-model'; }],
    ['non-chat-completion API', 'not-chat-completion', f => { f.ctx.mainApi = 'textgenerationwebui'; }],
    ['missing model', 'not-chat-completion', f => { f.ctx.getChatCompletionModel = () => undefined; }],
    ['group chat', 'group-chat', f => { f.ctx.groupId = 'g'; }],
    ['no chat ID', 'no-chat', f => { f.ctx.chatId = ''; }],
    ['no character', 'no-chat', f => { f.ctx.characterId = null; }],
    ['no chat array', 'no-chat', f => { f.ctx.chat = null; }],
    ['unsupported source', 'unsupported-source', f => { f.ctx.chatCompletionSettings.chat_completion_source = 'other'; }],
    ['offline', 'offline', f => { f.ctx.onlineStatus = 'no_connection'; }],
    ['native auto-swipe', 'auto-swipe', f => { f.ctx.powerUserSettings.auto_swipe = true; }],
    ['native chat auto-continue', 'auto-continue', f => {
        f.ctx.powerUserSettings.auto_continue = { enabled: true, allow_chat_completions: true };
    }],
    ['empty chat at request time', 'invalid-anchor', f => { f.ctx.chat.length = 0; }],
    ['system message at the end of the chat', 'invalid-anchor', f => { f.ctx.chat.push({ is_system: true, mes: '系统' }); }],
]) {
    test('passes through and reports: ' + name, async () => {
        const f = fixture();
        setup(f);
        await assertSkipped(f, await f.begin(), reason);
    });
}

for (const [name, reason, extra] of [
    ['tool request', 'tools', { tools: [{ type: 'function' }] }],
    ['tool choice', 'tools', { tool_choice: 'auto' }],
    ['JSON schema', 'structured-output', { json_schema: {} }],
    ['non-text response format', 'structured-output', { response_format: { type: 'json_object' } }],
    ['image request', 'multimodal', { request_images: true }],
    ['audio modality', 'multimodal', { modalities: ['text', 'audio'] }],
    ['image modality', 'multimodal', { modalities: ['text', 'image'] }],
    ['multiple choices', 'multi-choice', { n: '2' }],
    ['continue', 'unsupported-type', { type: 'continue' }],
    ['impersonate', 'unsupported-type', { type: 'impersonate' }],
    ['missing messages', 'invalid-payload', { messages: undefined }],
    ['invalid messages', 'invalid-payload', { messages: {} }],
    ['malformed modalities', 'invalid-payload', { modalities: { includes: 1 } }],
    ['non-coercible choice count', 'invalid-payload', { n: { toString: null, valueOf: null } }],
    ['request model mismatch', 'scope-changed', { model: 'second-model' }],
    ['request source mismatch', 'scope-changed', { chat_completion_source: 'openai' }],
]) {
    test('passes through and reports: ' + name, async () => {
        const f = fixture();
        await assertSkipped(f, await f.begin(extra), reason);
    });
}

test('a model lookup failure reports not-chat-completion without blocking the host', async () => {
    const f = fixture();
    const data = f.body();
    f.ctx.getChatCompletionModel = () => { throw new Error('no model'); };
    f.extension.start('normal', {}, false);
    f.extension.request(data);
    await assertSkipped(f, await f.send(data), 'not-chat-completion');
});

for (const [name, change] of [
    ['chat ID changed', f => { f.ctx.chatId = 'chat-2'; }],
    ['chat array replaced', f => { f.ctx.chat = f.ctx.chat.slice(); }],
    ['connection preset changed', f => { f.ctx.chatCompletionSettings.preset_settings_openai = 'another'; }],
]) {
    test('reports changed scope between generation start and request: ' + name, async () => {
        const f = fixture();
        const data = f.body();
        f.extension.start('normal', {}, false);
        change(f);
        f.extension.request(data);
        await assertSkipped(f, await f.send(data), 'scope-changed');
    });
}

test('malformed outgoing JSON reports invalid-payload and consumes pending state', async () => {
    const f = fixture();
    const data = f.body();
    f.extension.start('normal', {}, false);
    f.extension.request(data);
    const init = { method: 'POST', signal: f.native.signal, body: '{"messages":[' };
    await assertSkipped(f, await f.target.fetch(GENERATE_PATH, init), 'invalid-payload');
    assert.equal(f.calls[0].init, init);
    assert.match(await (await f.send(data)).text(), /后端的短回复/);
    assert.equal(f.calls.length, 2);
    assert.equal(f.calls[1].init.signal, f.native.signal);
    assert.deepEqual(f.stages, [['skipped', 0, 0, 'invalid-payload']]);
    assert.deepEqual(f.diagnostics, [['no-generation']]);
});

test('Custom ignores the preset web search flag and retries the original body unchanged', async () => {
    const f = fixture({ outcomes: [() => sse(complete('短')), () => sse(complete(finalText))] });
    const result = await f.begin({ enable_web_search: true });
    assert.equal(await result.text(), complete(finalText));
    assertOriginalRequestReused(f, 2);
    assert.equal(JSON.parse(f.calls[0].init.body).enable_web_search, true);
    assert.deepEqual(f.stages.map(stage => stage[0]), ['reading', 'waiting', 'reading', 'success']);
});

for (const source of ['openai', 'openrouter', 'makersuite', 'vertexai']) {
    test(source + ' skips web search with a diagnostic', async () => {
        const f = fixture({ source });
        await assertSkipped(f, await f.begin({ enable_web_search: true }), 'web-search');
    });
}

for (const type of ['normal', 'regenerate', 'swipe']) {
    test(type + ' retries with an assistant anchor without changing its text or swipes', async () => {
        const f = fixture({ outcomes: [() => sse(complete('短')), () => sse(complete(finalText))] });
        const anchor = assistantAnchor();
        f.ctx.chat.push(anchor);
        assert.equal(await (await f.begin({ type, response_format: { type: 'text' } })).text(), complete(finalText));
        assertOriginalRequestReused(f, 2);
        assert.equal(f.ctx.chat.length, 2);
        assert.equal(f.ctx.chat.at(-1), anchor);
        assert.deepEqual(anchor, assistantAnchor());
        assert.deepEqual(f.stages.at(-1), ['success', 1, 100]);
    });
}

test('swipe snapshots the last turn at request time, after host preparation', async () => {
    const f = fixture({ outcomes: [() => sse(complete(finalText))] });
    f.ctx.chat.push(assistantAnchor());
    const data = f.body({ type: 'swipe' });
    f.extension.start('swipe', {}, false);
    f.ctx.chat.at(-1).swipe_id = 0;
    f.ctx.chat.at(-1).mes = '第一个候选';
    f.extension.request(data);
    assert.equal(await (await f.send(data)).text(), complete(finalText));
    assert.deepEqual(f.stages.at(-1), ['success', 0, 100]);
});

for (const [name, change] of [
    ['swipe ID', chat => { chat.at(-1).swipe_id = 0; }],
    ['swipes length', chat => { chat.at(-1).swipes.push('额外候选'); }],
    ['swipes no longer an array', chat => { delete chat.at(-1).swipes; }],
    ['message text', chat => { chat.at(-1).mes = '修改后的文本'; }],
    ['message identity', chat => { chat[chat.length - 1] = { ...chat.at(-1) }; }],
    ['chat length with the same anchor', chat => { chat.unshift({ is_user: true, mes: '新增历史消息' }); }],
]) {
    test('swipe aborts during the retry wait when ' + name + ' changes', async () => {
        let resume;
        let waiting;
        const inBackoff = new Promise(resolve => { waiting = resolve; });
        const f = fixture({ wait: () => new Promise(resolve => { resume = resolve; waiting(); }) });
        f.ctx.chat.push(assistantAnchor());
        const job = f.begin({ type: 'swipe' });
        await Promise.race([inBackoff, job]);
        assert.equal(f.stages.at(-1)?.[0], 'waiting');
        change(f.ctx.chat);
        resume();
        await assert.rejects(job, { name: 'AbortError' });
        assert.equal(f.calls.length, 1);
        assert.deepEqual(f.stages.at(-1), ['cancelled', 0, 0]);
    });
}

test('a matched swipe with a stale anchor is rejected before sending any request', async () => {
    const f = fixture();
    f.ctx.chat.push(assistantAnchor());
    const data = f.body({ type: 'swipe' });
    f.extension.start('swipe', {}, false);
    f.extension.request(data);
    f.ctx.chat.at(-1).swipe_id = 0;
    f.extension.request(data); // A later notification must not refresh an already captured anchor.
    await assert.rejects(f.send(data), { name: 'AbortError' });
    assert.equal(f.calls.length, 0);
    assert.deepEqual(f.stages, [['cancelled', 0, 0]]);
});

const lwBaseKey = Symbol.for('lwbox.fetchBase');
const lwStackKey = Symbol.for('lwbox.fetchMiddlewareStack');
const lwComposedKey = Symbol.for('lwbox.fetch.composed');

function simulateLwbox(target, markComposed) {
    let calls = 0;
    let composed;
    target[lwBaseKey] = target.fetch;
    target[lwStackKey] = [next => (input, init) => {
        calls++;
        return next(input, init);
    }];
    function compose() {
        composed = target[lwStackKey].reduceRight((next, middleware) => middleware(next), target[lwBaseKey].bind(target));
        if (markComposed) composed[lwComposedKey] = true;
    }
    compose();
    Object.defineProperty(target, 'fetch', {
        configurable: true,
        get: () => composed,
        set(base) {
            target[lwBaseKey] = base;
            compose();
        },
    });
    return { get calls() { return calls; } };
}

for (const [name, lwboxFirst, markComposed] of [
    ['lwbox installed before retry', true, true],
    ['lwbox accessor without the composed marker', true, false],
    ['lwbox installed after retry', false, true],
]) {
    test(name + ' runs middleware once across two native fetches', async () => {
        let lwbox;
        const f = fixture({
            outcomes: [() => sse(complete('短')), () => sse(complete(finalText))],
            beforeInstall: lwboxFirst ? target => { lwbox = simulateLwbox(target, markComposed); } : undefined,
        });
        if (!lwboxFirst) lwbox = simulateLwbox(f.target, markComposed);
        assert.equal(f.target[lwBaseKey], f.extension.fetch);
        assert.notEqual(f.target.fetch, f.extension.fetch);
        assert.equal(await (await f.begin()).text(), complete(finalText));
        assertOriginalRequestReused(f, 2);
        assert.equal(lwbox.calls, 1);
        assert.deepEqual(f.stages.map(stage => stage[0]), ['reading', 'waiting', 'reading', 'success']);
    });
}

test('an ordinary writable fetch uses the current function and binds it to the target', async () => {
    const f = fixture({
        outcomes: [() => sse(complete('短')), () => sse(complete(finalText))],
        beforeInstall(target) {
            target[lwBaseKey] = () => assert.fail('an unmarked ordinary fetch must not use a stale lwbox base');
        },
    });
    const descriptor = Object.getOwnPropertyDescriptor(f.target, 'fetch');
    assert.equal(descriptor.get, undefined);
    assert.equal(descriptor.value, f.extension.fetch);
    assert.equal(await (await f.begin()).text(), complete(finalText));
    assertOriginalRequestReused(f, 2);
});

for (const markTarget of [false, true]) {
    test('identifies a lwbox marker on ' + (markTarget ? 'the target' : 'the fetch function') + ' without an accessor', async () => {
        const f = fixture({
            outcomes: [() => sse(complete('短')), () => sse(complete(finalText))],
            beforeInstall(target) {
                target[lwBaseKey] = target.fetch;
                target.fetch = () => assert.fail('the composed fetch must not be captured for retries');
                (markTarget ? target : target.fetch)[lwComposedKey] = true;
            },
        });
        assert.equal(await (await f.begin()).text(), complete(finalText));
        assertOriginalRequestReused(f, 2);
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

test('quiet and unrelated requests do not consume the pending foreground generation', async () => {
    const outcomes = [];
    const f = fixture({ outcomes });
    const intended = f.body();
    const quiet = f.body({ type: 'quiet', stream: false });
    f.extension.start('normal', {}, false);
    f.extension.request(intended);
    f.extension.start('quiet', {}, false);
    f.extension.request(quiet);
    assert.match(await (await f.send(quiet)).text(), /后端的短回复/);
    for (const input of ['/api/other', GENERATE_PATH + '/extra', 'https://example.invalid' + GENERATE_PATH,
        new URL('http://localhost:8123' + GENERATE_PATH), new Request('https://localhost' + GENERATE_PATH, { method: 'POST' })]) {
        assert.match(await (await f.send(intended, { input })).text(), /后端的短回复/);
        assert.equal(f.calls.at(-1).input, input);
    }
    const request = new Request('http://localhost' + GENERATE_PATH, { method: 'POST', body: '{}' });
    assert.match(await (await f.target.fetch(request, { method: 'GET' })).text(), /后端的短回复/);
    const other = f.body({ type: 'impersonate' });
    f.extension.request(other);
    assert.match(await (await f.send(other)).text(), /后端的短回复/);
    assert.deepEqual(f.stages, []);
    assert.deepEqual(f.diagnostics, [['generation-type-mismatch', { type: 'impersonate', expected: 'normal', ready: true }]]);
    assert.ok(f.calls.filter(call => call.input !== request).every(call => call.init.signal === f.native.signal));

    const callsBefore = f.calls.length;
    outcomes[callsBefore] = () => sse(complete(finalText));
    assert.equal(await (await f.send(intended)).text(), complete(finalText));
    assert.equal(f.calls.length, callsBefore + 1);
    assert.deepEqual(f.stages.map(stage => stage[0]), ['reading', 'success']);
    assert.notEqual(f.calls[callsBefore].init.signal, f.native.signal);
});

test('late settings listeners can edit the prompt and retries replay the final JSON exactly', async () => {
    const f = fixture({ outcomes: [() => sse(complete('短')), () => sse(complete(finalText))] });
    const data = f.body();
    f.extension.start('normal');
    f.extension.request(data);
    data.messages[0].content = 'edited by a later listener';
    data.messages.push({ role: 'system', content: 'added by a later listener' });
    data.temperature = 0.4;
    assert.equal(await (await f.send(data)).text(), complete(finalText));
    assertOriginalRequestReused(f, 2);
    assert.equal(f.calls[0].init.body, JSON.stringify(data));
});

for (const [extra, reason] of [
    [{ tools: [{ type: 'function' }] }, 'tools'],
    [{ model: 'second-model' }, 'scope-changed'],
    [{ chat_completion_source: 'openai' }, 'scope-changed'],
    [{ messages: null }, 'invalid-payload'],
]) {
    test('a late outgoing payload change still enforces ' + reason + ' for ' + Object.keys(extra)[0], async () => {
        const f = fixture();
        const data = f.body();
        f.extension.start('normal');
        f.extension.request(data);
        assert.deepEqual(f.stages, []);
        await assertSkipped(f, await f.send({ ...data, ...extra }), reason);
        assert.equal(f.calls[0].init.body, JSON.stringify({ ...data, ...extra }));
    });
}

test('the actual outgoing type and messages can repair a mismatched settings notification', async () => {
    const f = fixture({ outcomes: [() => sse(complete('短')), () => sse(complete(finalText))] });
    const data = f.body({ type: 'continue', messages: undefined });
    f.extension.start('normal');
    f.extension.request(data);
    assert.deepEqual(f.stages, []);
    data.type = 'normal';
    data.messages = [{ role: 'user', content: 'filled later' }];
    assert.equal(await (await f.send(data)).text(), complete(finalText));
    assertOriginalRequestReused(f, 2);
});

test('outer fetch middleware can change and reserialize the body without running on internal retries', async () => {
    const f = fixture({ outcomes: [() => normalJson('短'), () => normalJson(finalText)] });
    const next = f.target.fetch;
    let middlewareCalls = 0;
    f.target.fetch = (input, init) => {
        middlewareCalls++;
        const data = JSON.parse(init.body);
        return next(input, { ...init, body: JSON.stringify({ ...data, stream: false, temperature: 0.5 }, null, 2) });
    };
    assert.equal((await (await f.begin()).json()).choices[0].message.content, finalText);
    assertOriginalRequestReused(f, 2);
    assert.equal(middlewareCalls, 1);
    assert.equal(f.calls[0].init.body, JSON.stringify(f.body({ stream: false, temperature: 0.5 }), null, 2));
});

test('retries replay the inspected body even if middleware changes its init object during backoff', async () => {
    let resume;
    const f = fixture({
        outcomes: [() => sse(complete('短')), () => sse(complete(finalText))],
        wait: () => new Promise(resolve => { resume = resolve; }),
    });
    const data = f.body();
    const body = JSON.stringify(data);
    const init = { method: 'POST', body };
    f.extension.start(data.type);
    f.extension.request(data);
    const job = f.target.fetch(GENERATE_PATH, init);
    await tick();
    init.body = JSON.stringify({ ...data, tools: [{ type: 'function' }] });
    resume();
    assert.equal(await (await job).text(), complete(finalText));
    assertOriginalRequestReused(f, 2);
    assert.equal(f.calls[0].init.body, body);
});

const localUrl = 'http://localhost' + GENERATE_PATH;
for (const [name, input, method] of [
    ['an absolute string', localUrl, 'pOsT'],
    ['a path with a query', GENERATE_PATH + '?profile=test', 'POST'],
    ['a URL object', new URL(localUrl + '?profile=test'), 'POST'],
    ['a Request with a string override', new Request(localUrl, { method: 'POST', body: 'ignored original body' }), undefined],
    ['a Request with overridden method and body', new Request(localUrl), 'POST'],
]) {
    test('matches same-origin POST using ' + name, async () => {
        const f = fixture({ outcomes: [() => sse(complete('短')), () => sse(complete(finalText))] });
        const data = f.body();
        f.extension.start(data.type);
        f.extension.request(data);
        const init = { method, signal: f.native.signal, body: JSON.stringify(data) };
        assert.equal(await (await f.target.fetch(input, init)).text(), complete(finalText));
        assertOriginalRequestReused(f, 2);
        assert.equal(f.calls[0].input, input);
        if (input instanceof Request) assert.equal(input.bodyUsed, false);
    });
}

test('a Request without a string body override is diagnosed and passed through unread', async () => {
    const f = fixture();
    const data = f.body();
    const serialized = JSON.stringify(data);
    const request = new Request(localUrl, { method: 'POST', body: serialized });
    f.extension.start(data.type);
    f.extension.request(data);
    assert.match(await (await f.target.fetch(request)).text(), /后端的短回复/);
    assert.deepEqual(f.calls, [{ input: request, init: undefined }]);
    assert.deepEqual(f.stages, [['skipped', 0, 0, 'invalid-payload']]);
    assert.equal(request.bodyUsed, false);
    assert.equal(await request.text(), serialized);
});

for (const type of ['', undefined, null]) {
    test('normalizes ' + (type === undefined ? 'undefined' : JSON.stringify(type)) + ' to normal', async () => {
        const f = fixture({ outcomes: [() => sse(complete('短')), () => sse(complete(finalText))] });
        assert.equal(await (await f.begin({ type })).text(), complete(finalText));
        assertOriginalRequestReused(f, 2);
    });
}

test('missing signal and settings-ready event do not prevent retries', async () => {
    const f = fixture({ outcomes: [() => sse(complete('短')), () => sse(complete(finalText))] });
    f.extension.start('normal');
    const init = { method: 'POST', body: JSON.stringify(f.body()) };
    assert.equal(await (await f.target.fetch(GENERATE_PATH, init)).text(), complete(finalText));
    assertOriginalRequestReused(f, 2);
    assert.ok(f.calls[0].init.signal instanceof AbortSignal);
    assert.equal(f.calls[0].init.signal, f.calls[1].init.signal);
});

for (const requestSignal of [false, true]) {
    test(requestSignal ? 'links the Request signal when init.signal is omitted' : 'panel cancel works without a host signal', async () => {
        let bodyCancelled = false;
        const f = fixture({ outcomes: [() => new Response(new ReadableStream({ cancel() { bodyCancelled = true; } }))] });
        const data = f.body();
        f.extension.start(data.type);
        f.extension.request(data);
        const input = requestSignal ? new Request(localUrl, { method: 'POST', signal: f.native.signal }) : GENERATE_PATH;
        const job = f.target.fetch(input, { method: 'POST', body: JSON.stringify(data) });
        await tick();
        if (requestSignal) f.native.abort();
        else f.extension.cancel();
        await assert.rejects(job, { name: 'AbortError' });
        assert.equal(bodyCancelled, true);
        assert.equal(f.calls.length, 1);
        assert.deepEqual(f.stages.at(-1), ['cancelled', 0, 0]);
    });
}

test('a pending foreground generation is still intercepted after 30 seconds', async t => {
    let now = 0;
    t.mock.method(performance, 'now', () => now);
    const f = fixture({ outcomes: [() => sse(complete('短')), () => sse(complete(finalText))] });
    const data = f.body();
    f.extension.start(data.type);
    f.extension.request(data);
    now += 30_000;
    assert.equal(performance.now(), 30_000);
    assert.equal(await (await f.send(data)).text(), complete(finalText));
    assertOriginalRequestReused(f, 2);
});

test('generation end clears pending state and an unowned POST is diagnostic-only', async t => {
    const debug = t.mock.method(console, 'debug', () => {});
    const f = fixture({ useConsole: true });
    const data = f.body();
    f.extension.start(data.type);
    f.extension.request(data);
    f.extension.end();
    await assertSkipped(f, await f.send(data));
    assert.equal(debug.mock.callCount(), 1);
    const [prefix, message, details] = debug.mock.calls[0].arguments;
    assert.equal(prefix, '[st-short-reply-retry]');
    assert.match(message, /未接管/);
    assert.equal(details.reason, 'no-generation');
});

test('a reported start skip survives a quiet request and is not overwritten by the foreground POST', async () => {
    const f = fixture();
    const data = f.body({ type: 'continue' });
    f.extension.start(data.type);
    f.extension.request(data);
    assert.match(await (await f.send(f.body({ type: 'quiet' }))).text(), /后端的短回复/);
    assert.match(await (await f.send(data)).text(), /后端的短回复/);
    assert.match(await (await f.send(data)).text(), /后端的短回复/);
    assert.deepEqual(f.stages, [['skipped', 0, 0, 'unsupported-type']]);
    assert.deepEqual(f.diagnostics, [['start-already-skipped'], ['no-generation']]);
});

test('generation end, dry runs and concurrent unowned POSTs do not disturb a live retry', async () => {
    let resume;
    const f = fixture({
        outcomes: [() => sse(complete('短')), () => sse(complete('其他请求')), () => sse(complete(finalText))],
        wait: () => new Promise(resolve => { resume = resolve; }),
    });
    const job = f.begin();
    await tick();
    f.extension.end();
    f.extension.start('normal', {}, true);
    assert.match(await (await f.send(f.body())).text(), /其他请求/);
    assert.equal(f.calls[1].init.signal, f.native.signal);
    assert.deepEqual(f.stages.map(stage => stage[0]), ['reading', 'waiting']);
    assert.deepEqual(f.diagnostics, [['retry-in-progress']]);
    resume();
    assert.equal(await (await job).text(), complete(finalText));
    assert.equal(f.calls.length, 3);
});

test('a host console override that throws does not prevent an enabled pass-through', async t => {
    t.mock.method(console, 'debug', () => { throw new Error('host console override'); });
    const f = fixture({ useConsole: true });
    await assertSkipped(f, await f.send(f.body()));
});

test('an unexpected retry error reports failed and releases the session', async () => {
    const failure = new Error('retry timer failed');
    const f = fixture({
        outcomes: [() => sse(complete('短')), () => sse(complete(finalText))],
        wait: async () => { throw failure; },
    });
    await assert.rejects(f.begin(), failure);
    assert.deepEqual(f.stages.at(-1), ['failed', 0, 0]);
    assert.equal(await (await f.begin()).text(), complete(finalText));
    assert.equal(f.calls.length, 2);
});

test('backoff is bounded and wakeable by cancellation', async () => {
    assert.deepEqual([1, 2, 3, 4, 10].map(retryDelay), [1500, 3000, 6000, 6000, 6000]);
    const session = new AbortController();
    const delay = waitForRetry(6000, session.signal);
    session.abort();
    await delay;
});
