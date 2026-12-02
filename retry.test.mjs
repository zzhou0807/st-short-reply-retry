import test from 'node:test';
import assert from 'node:assert/strict';
import { countBody, MAX_RETRIES, retryDelay, waitForRetry } from './retry-core.mjs';
import { createIntegration } from './integration.mjs';

const message = '好'.repeat(100);
const input = () => ({ is_user: true, mes: '一条用户消息' });
const answer = (mes, rest = {}) => ({ is_user: false, mes, ...rest });
const tick = () => new Promise(resolve => setImmediate(resolve));

function fixture({ outcomes = [], wait, outcomeError } = {}) {
    const settings = { enabled: true, models: ['legacy-model'] };
    const ctx = {
        chat: [], chatId: 'chat-1', characterId: '0', mainApi: 'openai', onlineStatus: 'connected',
        powerUserSettings: {}, chatCompletionSettings: { chat_completion_source: 'custom', custom_url: 'local' },
        getChatCompletionModel: () => 'legacy-model',
    };
    let busy = false;
    let calls = 0;
    const stages = [];
    const ready = (fields = {}) => retry.request({ model: ctx.getChatCompletionModel(), ...fields });
    const retry = createIntegration({
        getContext: () => ctx, read: () => settings, isBusy: () => busy,
        report: (stage, index, count) => stages.push([stage, index, count]),
        wait: wait ?? (async () => {}), defer: fn => setImmediate(fn),
        async generate() {
            assert.equal(busy, false, 'must not overlap another request');
            busy = true;
            retry.start('regenerate', { automatic_trigger: true }, false);
            if (!ctx.chat.at(-1).is_user) ctx.chat.pop();
            ready();
            const next = calls++;
            if (outcomes[next] !== null) ctx.chat.push(answer(outcomes[next] ?? '短'));
            retry.end(ctx.chat.length);
            await Promise.resolve();
            busy = false;
            if (outcomes[next] === null) throw outcomeError ?? new TypeError('Network error');
        },
    });
    function original(text, { data = {}, abort = false, duplicateEnd = false, started = true, kind = 'normal' } = {}) {
        retry.start(kind, {}, false);
        ctx.chat.push(input());
        if (started) ready(data);
        if (text !== null) ctx.chat.push(typeof text === 'string' ? answer(text) : text);
        retry.end(ctx.chat.length);
        if (duplicateEnd) retry.end(ctx.chat.length);
        if (abort) retry.cancel();
    }
    return { ctx, settings, stages, retry, original, stats: () => calls, setBusy: value => { busy = value; } };
}

test('counts Chinese characters and grapheme clusters, not whitespace; exactly 100 qualifies', () => {
    assert.equal(countBody(' 中文\n\u200b 👨‍👩‍👧‍👦 e\u0301'), 4);
    assert.equal(countBody(' \n'), 0);
    assert.equal(countBody(message.slice(1)), 99);
    assert.equal(countBody(message), 100);
});

test('short reply is replaced and the user message remains a single identical object', async () => {
    const f = fixture({ outcomes: ['还是短', message] });
    f.original('短', { duplicateEnd: true });
    const firstUser = f.ctx.chat[0];
    await tick();
    assert.equal(f.stats(), 2);
    assert.equal(f.ctx.chat[0], firstUser);
    assert.equal(f.ctx.chat.length, 2);
    assert.equal(f.ctx.chat[1].mes, message);
    assert.deepEqual(f.stages.at(-1), ['success', 2, 100]);
});

test('retries separate turns on two allowed models and ignores a third model', async () => {
    const f = fixture({ outcomes: [message, message] });
    f.settings.models.push('another-legacy-model');
    f.original('短');
    await tick();
    assert.equal(f.stats(), 1);
    f.ctx.getChatCompletionModel = () => 'another-legacy-model';
    f.original('短');
    await tick();
    assert.equal(f.stats(), 2);
    assert.equal(f.ctx.chat.at(-1).mes, message);
    f.ctx.getChatCompletionModel = () => 'different-model';
    f.original('短');
    await tick();
    assert.equal(f.stats(), 2);
});

test('request for a different allowed model does not count as the selected model request', async () => {
    const f = fixture();
    f.settings.models.push('another-legacy-model');
    f.original('短', { data: { model: 'another-legacy-model' } });
    await tick();
    assert.equal(f.stats(), 0);
});

test('original request plus no more than ten retries on continuously short replies', async () => {
    const f = fixture();
    f.original('短');
    await tick();
    assert.equal(f.stats(), MAX_RETRIES);
    assert.deepEqual(f.stages.at(-1), ['limit', 10, 1]);
    assert.equal(f.ctx.chat.length, 2);
});

test('a sent request with no reply, then a network error on retry, can recover', async () => {
    const f = fixture({ outcomes: [null, message] });
    f.original(null);
    await tick();
    assert.equal(f.stats(), 2);
    assert.deepEqual(f.stages[0], ['waiting', 1, 0]);
    assert.deepEqual(f.stages.at(-1), ['success', 2, 100]);
});

test('placeholder with no body counts as empty; reasoning alone is not counted', async () => {
    const f = fixture({ outcomes: [message] });
    f.original(answer('...', { extra: { reasoning: message } }));
    await tick();
    assert.deepEqual(f.stages[0], ['waiting', 1, 0]);
});

test('known fatal errors during automatic retry stop the chain', async () => {
    const f = fixture({ outcomes: [null, message], outcomeError: Error('Got response status 401') });
    f.original(null);
    await tick();
    assert.equal(f.stats(), 1);
    assert.equal(f.stages.at(-1)[0], 'not-retried');
});

for (const [name, prepare, text, options] of [
    ['100-character reply', () => {}, message, {}],
    ['cancelled generation', () => {}, '', { abort: true }],
    ['no model request dispatched', () => {}, null, { started: false }],
    ['different sent model', () => {}, '短', { data: { model: 'new-model' } }],
    ['different selected model', f => { f.ctx.getChatCompletionModel = () => 'new-model'; }, '短', {}],
    ['group chat', f => { f.ctx.groupId = 'g'; }, '短', {}],
    ['extension disabled', f => { f.settings.enabled = false; }, '短', {}],
    ['native auto-swipe', f => { f.ctx.powerUserSettings.auto_swipe = true; }, '短', {}],
    ['tool calls', () => {}, '短', { data: { tools: [{ type: 'function' }] } }],
    ['JSON-schema reply', () => {}, '短', { data: { json_schema: {} } }],
    ['old swipe variants', () => {}, answer('短', { swipes: ['短', '另一个版本'] }), {}],
    ['media attachment', () => {}, answer('短', { extra: { media: ['example'] } }), {}],
    ['continuation', () => {}, '短', { kind: 'continue' }],
]) {
    test(`does not retry: ${name}`, async () => {
        const f = fixture();
        prepare(f);
        f.original(text, options);
        await tick();
        assert.equal(f.stats(), 0);
    });
}

for (const [name, change] of [
    ['switches chat', f => { f.ctx.chatId = 'chat-2'; }],
    ['changes upstream', f => { f.ctx.chatCompletionSettings.custom_url = 'other'; }],
    ['edits user text', f => { f.ctx.chat[0].mes = 'edited'; }],
    ['edits the assistant reply', f => { f.ctx.chat[1].mes = 'edited'; }],
    ['switches model', f => { f.ctx.getChatCompletionModel = () => 'new'; }],
    ['switches to another allowed model', f => {
        f.settings.models.push('another-legacy-model');
        f.ctx.getChatCompletionModel = () => 'another-legacy-model';
    }],
    ['removes the current model from the allowlist', f => { f.settings.models = ['another-legacy-model']; }],
    ['starts another generation', f => f.retry.start('continue', {}, false)],
    ['hits Stop', f => f.retry.cancel()],
    ['opens the message editor or another request locks the UI', f => f.setBusy(true)],
]) {
    test(`cancels pending request if user ${name}`, async () => {
        let release;
        const f = fixture({ wait: () => new Promise(resolve => { release = resolve; }) });
        f.original('短');
        await tick();
        assert.equal(typeof release, 'function');
        change(f);
        release();
        await tick();
        assert.equal(f.stats(), 0);
        assert.equal(f.stages.at(-1)[0], 'cancelled');
    });
}

test('backoff is bounded, and cancellation interrupts an outstanding backoff timer', async () => {
    assert.deepEqual([1, 2, 3, 4, 10].map(retryDelay), [1500, 3000, 6000, 6000, 6000]);
    const session = new AbortController();
    const delay = waitForRetry(6000, session.signal);
    session.abort();
    await delay;
});
