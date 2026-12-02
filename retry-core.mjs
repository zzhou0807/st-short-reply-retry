export const MIN_CHARACTERS = 100;
export const MAX_RETRIES = 10;

const segmenter = typeof Intl.Segmenter === 'function'
    ? new Intl.Segmenter(undefined, { granularity: 'grapheme' })
    : null;

export function countBody(text) {
    const body = String(text ?? '').trim();
    const units = segmenter ? segmenter.segment(body) : body;
    let count = 0;
    for (const unit of units) {
        const value = typeof unit === 'string' ? unit : unit.segment;
        if (/[^\s\p{Default_Ignorable_Code_Point}]/u.test(value)) count++;
        // No need to count the rest of a qualifying reply.
        if (count >= MIN_CHARACTERS) break;
    }
    return count;
}

export function retryDelay(nextAttempt) {
    return Math.min(1500 * 2 ** (nextAttempt - 1), 6000);
}

export function waitForRetry(ms, signal) {
    return new Promise(resolve => {
        if (signal.aborted) return resolve();
        const done = () => {
            clearTimeout(timer);
            signal.removeEventListener('abort', done);
            resolve();
        };
        const timer = setTimeout(done, ms);
        signal.addEventListener('abort', done, { once: true });
    });
}

// observe/retry return null for unknown, unsafe, or unsupported outcomes.
// Keep the original attempt outside this budget, and charge one slot before
// calling the host, even if it throws or fails to produce a reply.
export async function runRetryLoop(initial, { signal, isCurrent, retry, update, wait = waitForRetry }) {
    let result = initial;
    for (let attempt = 0; ; attempt++) {
        if (signal.aborted || !result || !isCurrent(result)) return;
        if (result.count >= MIN_CHARACTERS) {
            if (attempt) update('success', attempt, result.count);
            return;
        }
        if (attempt === MAX_RETRIES) {
            update('limit', attempt, result.count);
            return;
        }
        const next = attempt + 1;
        update('waiting', next, result.count);
        await wait(retryDelay(next), signal);
        if (signal.aborted || !isCurrent(result)) return;
        update('retrying', next, result.count);
        result = await retry(result);
        if (!signal.aborted && !result) update('not-retried', next);
    }
}
