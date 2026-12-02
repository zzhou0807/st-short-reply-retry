import { countBody, MAX_RETRIES, MIN_CHARACTERS, retryDelay, waitForRetry } from './retry-core.mjs';

const MAX_BYTES = 8 * 1024 * 1024;
const RETRYABLE_STATUS = new Set([408, 425, 500, 502, 503, 504]);
const GOOGLE_SOURCES = new Set(['makersuite', 'vertexai']);
const PERMANENT_ERROR = /quota|rate.?limit|resource_exhausted|unauthenticated|unauthorized|authentication|permission.?denied|forbidden|invalid.?request|invalid.?argument|invalid.?api.?key|insufficient.?balance|not.?found|moderation|content.?filter|(?:prompt|candidate) (?:was )?blocked|额度不足|余额不足|限流/i;
const TEMPORARY_ERROR = /do request failed|connection reset|econnreset|socket hang.?up|timed?.?out|timeout|overloaded|temporarily unavailable|service unavailable|bad gateway|internal_server_error|fetch failed|network error|(?:candidate text empty|returned no candidate)/i;

function errorKind(data) {
    if (!(data?.error || data?.quota_error || data?.detail || (typeof data?.message === 'string' && !data?.choices && !data?.candidates))) return null;
    const error = data.error;
    const code = Number(error?.status_code ?? error?.statusCode ?? error?.code ?? error?.status ?? data.status);
    const description = [error, error?.message, error?.type, error?.code, error?.status, data.message, data.detail]
        .filter(value => typeof value === 'string').join(' ');
    if (data.quota_error || (code >= 400 && code < 500 && !RETRYABLE_STATUS.has(code)) || PERMANENT_ERROR.test(description)) return 'blocked';
    if (RETRYABLE_STATUS.has(code) || TEMPORARY_ERROR.test(description)) return 'transient';
    return 'unknown';
}

function parseJson(text) {
    try { return JSON.parse(text); } catch { return null; }
}

function bodyCount(parts) {
    const body = parts.join('').replace(/<(think|thinking)\b[^>]*>[\s\S]*?(?:<\/\1\s*>|$)/gi, '');
    return countBody(body);
}

function readPart(data, google, streaming) {
    const reason = errorKind(data);
    if (reason) return { reason };
    const options = google ? data?.candidates : data?.choices;
    const candidate = options?.[0];
    if (options?.length > 1 || (candidate?.index != null && candidate.index !== 0)) return { reason: 'unsupported' };
    const parts = google ? candidate?.content?.parts : data?.responseContent?.parts;
    const rawFinish = google ? candidate?.finishReason : candidate?.finish_reason;
    const finished = rawFinish === (google ? 'STOP' : 'stop');
    if (rawFinish === (google ? 'MAX_TOKENS' : 'length')) return { reason: 'incomplete' };
    if (data?.promptFeedback?.blockReason || (rawFinish && !finished) || candidate?.message?.refusal || candidate?.delta?.refusal) return { reason: 'blocked' };
    if (candidate?.delta?.tool_calls?.length || candidate?.message?.tool_calls?.length || candidate?.delta?.function_call || candidate?.message?.function_call
        || candidate?.delta?.images?.length || candidate?.message?.images?.length || candidate?.delta?.audio || candidate?.message?.audio
        || parts?.some?.(part => part?.functionCall || part?.inlineData || part?.fileData || part?.executableCode || part?.codeExecutionResult)) return { reason: 'unsupported' };
    const content = google ? parts?.find?.(part => part && !part.thought)?.text
        : streaming ? candidate?.delta?.content ?? candidate?.message?.content ?? candidate?.text
            : candidate?.message?.content ?? candidate?.text;
    if (content != null && typeof content !== 'string') return { reason: 'unsupported' };
    return { text: content ?? '', finished, hasCandidate: !!candidate };
}

export function inspectWire(wire, { stream, source }) {
    if (!stream || wire.trimStart().startsWith('{')) {
        const data = parseJson(wire);
        const error = errorKind(data);
        if (error) return { reason: error, count: 0 };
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
    // The trailing string is not a line unless a newline actually ended it.
    for (let i = 0; i < lines.length - 1; i++) {
        const line = lines[i];
        if (line === 'data' || line.startsWith('data:')) frame.push(line.slice(5).replace(/^ /, ''));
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
    // Neither a gracefully closed socket nor [DONE] alone proves the model finished.
    const terminated = finished && (done || (frame.length === 0 && lines.at(-1) === ''));
    return { reason: terminated && candidate ? 'finished' : 'incomplete', count: bodyCount(parts) };
}

async function buffer(response, signal) {
    if (!response.body) return { blob: new Blob() };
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
            if (size > MAX_BYTES) { stop(); return { reason: 'too-large' }; }
            chunks.push(value);
        }
        return { blob: new Blob(chunks) };
    } catch {
        signal.throwIfAborted();
        return { reason: 'transient' };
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

function failure(reason) {
    const message = {
        limit: `后台重试已达到 ${MAX_RETRIES} 次，仍未取得完整且不少于 ${MIN_CHARACTERS} 字的正文。这轮没有显示任何候选回复。`,
        blocked: '上游拒绝了请求、触发限额或返回非正常结束状态；已停止后台重试。',
        unknown: '上游返回未识别的错误；已停止后台重试。',
        unsupported: '此结果不是受支持的文本回复；已停止后台重试。',
        'too-large': '响应超过后台缓冲上限（8 MiB）；已停止重试。',
    }[reason];
    return new Response(JSON.stringify({ error: { message } }), { status: 502, headers: { 'Content-Type': 'application/json' } });
}

export async function fetchQualified(send, { signal, isCurrent, update, stream, source, wait = waitForRetry }) {
    const check = () => {
        signal.throwIfAborted();
        if (!isCurrent()) throw new DOMException('Generation context changed', 'AbortError');
    };
    let lastCount = 0;
    for (let attempt = 0; attempt <= MAX_RETRIES; attempt++) {
        check();
        if (attempt) {
            update('waiting', attempt, lastCount);
            await wait(retryDelay(attempt), signal);
            check();
        }
        update('reading', attempt, lastCount);
        let response;
        try {
            response = await send(signal);
        } catch (error) {
            check();
            if (!(error instanceof TypeError)) throw error;
            lastCount = 0;
            continue;
        }
        if (signal.aborted || !isCurrent()) {
            void response.body?.cancel().catch(() => {});
            check();
        }
        if (response.type === 'opaqueredirect') { update('failed', attempt, 0); return failure('blocked'); }
        if (!response.ok && !RETRYABLE_STATUS.has(response.status)) {
            update('failed', attempt, 0);
            return response; // Let SillyTavern display ordinary HTTP errors, without retrying them.
        }
        const buffered = await buffer(response, signal);
        check();
        if (buffered.reason === 'transient') { lastCount = 0; continue; }
        if (buffered.reason) { update('failed', attempt, 0); return failure(buffered.reason); }
        const wire = await buffered.blob.text();
        check();
        const observed = inspectWire(wire, { stream, source });
        lastCount = observed.count;
        if (['blocked', 'unknown', 'unsupported'].includes(observed.reason)) {
            // A transient transport status can wrap an unclassified generic {error:true}.
            if (observed.reason === 'unknown' && !response.ok) continue;
            update('failed', attempt, lastCount);
            return response.ok ? failure(observed.reason) : replay(response, buffered.blob);
        }
        if (response.ok && observed.reason === 'finished' && lastCount >= MIN_CHARACTERS) {
            update('success', attempt, lastCount);
            return replay(response, buffered.blob);
        }
    }
    update('limit', MAX_RETRIES, lastCount);
    return failure('limit');
}
