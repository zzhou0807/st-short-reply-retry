import { countBody, MAX_RETRIES, MIN_CHARACTERS, retryDelay, waitForRetry } from './retry-core.mjs';

const MAX_BYTES = 8 * 1024 * 1024;
const GOOGLE_SOURCES = new Set(['makersuite', 'vertexai']);

function hasError(data) {
    return !!(data?.error || data?.quota_error || data?.detail
        || (typeof data?.message === 'string' && !data?.choices && !data?.candidates));
}

function parseJson(text) {
    try { return JSON.parse(text); } catch { return null; }
}

function bodyCount(parts) {
    const body = parts.join('').replace(/<(think|thinking)\b[^>]*>[\s\S]*?(?:<\/\1\s*>|$)/gi, '');
    return countBody(body);
}

function readPart(data, google, streaming) {
    if (hasError(data)) return { reason: 'upstream-error' };
    const options = google ? data?.candidates : data?.choices;
    const candidate = options?.[0];
    if (options?.length > 1 || (candidate?.index != null && candidate.index !== 0)) return { reason: 'unsupported' };
    const parts = google ? candidate?.content?.parts : data?.responseContent?.parts;
    const rawFinish = google ? (candidate?.finishReason ?? candidate?.finish_reason) : (candidate?.finish_reason ?? candidate?.finishReason);
    const finish = typeof rawFinish === 'string' ? rawFinish.trim().toLowerCase() : '';
    const finished = finish === 'stop';
    if (finish === 'length' || finish === 'max_tokens') return { reason: 'incomplete' };
    if (data?.promptFeedback?.blockReason || (finish && !finished) || candidate?.message?.refusal || candidate?.delta?.refusal) return { reason: 'blocked' };
    if (parts != null && !Array.isArray(parts)) return { reason: 'unsupported' };
    if (candidate?.delta?.tool_calls?.length || candidate?.message?.tool_calls?.length || candidate?.delta?.function_call || candidate?.message?.function_call
        || candidate?.delta?.images?.length || candidate?.message?.images?.length || candidate?.delta?.audio || candidate?.message?.audio
        || parts?.some(part => part?.functionCall || part?.inlineData || part?.fileData || part?.executableCode || part?.codeExecutionResult)) return { reason: 'unsupported' };
    if (google) {
        const texts = [];
        for (const part of parts ?? []) {
            if (part?.thought || part?.text == null) continue;
            if (typeof part.text !== 'string') return { reason: 'unsupported' };
            texts.push(part.text);
        }
        return { text: texts.join(''), finished, hasCandidate: !!candidate };
    }
    const content = streaming ? candidate?.delta?.content ?? candidate?.message?.content ?? candidate?.text
        : candidate?.message?.content ?? candidate?.text;
    if (content != null && typeof content !== 'string') return { reason: 'unsupported' };
    return { text: content ?? '', finished, hasCandidate: !!candidate };
}

export function inspectWire(wire, { stream, source }) {
    if (!stream || wire.trimStart().startsWith('{')) {
        const data = parseJson(wire);
        if (hasError(data)) return { reason: 'upstream-error', count: 0 };
        if (stream || !data) return { reason: 'incomplete', count: 0 };
        const part = readPart(data, false, false); // SillyTavern wraps native Google JSON as choices[].message.
        if (part.reason) return { reason: part.reason, count: 0 };
        return { reason: part.hasCandidate ? 'finished' : 'incomplete', count: bodyCount([part.text]) };
    }

    const google = GOOGLE_SOURCES.has(source);
    const lines = wire.replace(/\r\n?/g, '\n').split('\n');
    const parts = [];
    let frame = [];
    let finished = false;
    let candidate = false;
    let done = false;
    const collectData = line => {
        if (line === 'data' || line.startsWith('data:')) frame.push(line.slice(5).replace(/^ /, ''));
    };
    // The trailing string is not a line unless a newline actually ended it.
    for (let i = 0; i < lines.length - 1; i++) {
        const line = lines[i];
        collectData(line);
        if (line !== '' || frame.length === 0) continue;
        const payload = frame.join('\n').trim();
        frame = [];
        if (payload === '[DONE]') { done = true; break; }
        if (!payload) continue;
        const data = parseJson(payload);
        if (!data) return { reason: 'incomplete', count: bodyCount(parts) };
        const part = readPart(data, google, true);
        if (part.reason) return { reason: part.reason, count: bodyCount(parts) };
        parts.push(part.text);
        candidate ||= part.hasCandidate;
        finished ||= part.finished;
    }
    // Only [DONE] may be dispatched without a terminating blank line; never parse trailing JSON.
    if (!done) {
        collectData(lines.at(-1));
        done = frame.length > 0 && frame.join('\n').trim() === '[DONE]';
    }
    // Neither a gracefully closed socket nor [DONE] alone proves the model finished.
    const terminated = finished && (done || (frame.length === 0 && lines.at(-1) === ''));
    return { reason: terminated && candidate ? 'finished' : 'incomplete', count: bodyCount(parts) };
}

async function buffer(response, signal) {
    if (!response.body) return new Blob();
    const reader = response.body.getReader();
    const stop = () => { void reader.cancel().catch(() => {}); };
    signal.addEventListener('abort', stop, { once: true });
    const chunks = [];
    let size = 0;
    try {
        signal.throwIfAborted();
        while (true) {
            const { done, value } = await reader.read();
            signal.throwIfAborted();
            if (done) break;
            size += value.byteLength;
            if (size > MAX_BYTES) { stop(); return null; }
            chunks.push(value);
        }
        return new Blob(chunks);
    } finally {
        signal.removeEventListener('abort', stop);
        reader.releaseLock();
    }
}

function replay(original, blob) {
    const headers = new Headers(original.headers);
    for (const key of ['Content-Encoding', 'Content-Length', 'Transfer-Encoding']) headers.delete(key);
    return new Response(blob, { status: original.status, statusText: original.statusText, headers });
}

function failure(last) {
    // Only show safe status information, never the discarded response or any of its text.
    const summary = last.reason === 'http-error'
        ? (last.status ? `HTTP ${last.status}` : '未收到可读的 HTTP 响应')
        : ({
            finished: `正文只有 ${last.count} 字`,
            'request-failed': '请求失败或读取回复中断',
            'upstream-error': '上游返回错误',
            blocked: '回复未正常结束',
            unsupported: '响应不是受支持的文本回复',
            incomplete: '没有收到完整的回复',
            'too-large': '响应超过后台缓冲上限（8 MiB）',
        })[last.reason];
    const message = `后台重试已达到 ${MAX_RETRIES} 次，仍未取得完整且不少于 ${MIN_CHARACTERS} 字的正文。最后一次：${summary}。`;
    return new Response(JSON.stringify({ error: { message } }), { status: 502, headers: { 'Content-Type': 'application/json' } });
}

export async function fetchQualified(send, { signal, isCurrent, update, stream, source, wait = waitForRetry }) {
    const check = () => {
        signal.throwIfAborted();
        if (!isCurrent()) throw new DOMException('Generation context changed', 'AbortError');
    };
    let last = { count: 0 };
    for (let attempt = 0; attempt <= MAX_RETRIES; attempt++) {
        check();
        if (attempt) {
            update('waiting', attempt, last.count);
            await wait(retryDelay(attempt), signal);
            check();
        }
        update('reading', attempt, last.count);
        let accepted;
        try {
            const response = await send(signal);
            const discard = () => { void response.body?.cancel().catch(() => {}); };
            if (signal.aborted || !isCurrent()) {
                discard();
                check();
            }
            if (!response.ok) {
                // Non-2xx results never contain a qualified reply, regardless of the status code.
                discard();
                last = { reason: 'http-error', status: response.status, count: 0 };
                continue;
            }
            const blob = await buffer(response, signal);
            check();
            if (!blob) {
                last = { reason: 'too-large', count: 0 };
                continue;
            }
            const wire = await blob.text();
            check();
            last = inspectWire(wire, { stream, source });
            if (last.reason === 'finished' && last.count >= MIN_CHARACTERS) accepted = replay(response, blob);
        } catch {
            check(); // Only an actual cancellation/context change terminates early.
            last = { reason: 'request-failed', count: 0 };
        }
        if (accepted) {
            update('success', attempt, last.count);
            return accepted;
        }
    }
    update('limit', MAX_RETRIES, last.count);
    return failure(last);
}
