import { fetchQualified } from './buffered-response.mjs';

export const GENERATE_PATH = '/api/backends/chat-completions/generate';
export const SKIP_REASONS = Object.freeze({
    AUTOMATIC_TRIGGER: 'automatic-trigger',
    UNSUPPORTED_TYPE: 'unsupported-type',
    NOT_CHAT_COMPLETION: 'not-chat-completion',
    MODEL_NOT_ALLOWED: 'model-not-allowed',
    GROUP_CHAT: 'group-chat',
    NO_CHAT: 'no-chat',
    UNSUPPORTED_SOURCE: 'unsupported-source',
    OFFLINE: 'offline',
    AUTO_SWIPE: 'auto-swipe',
    AUTO_CONTINUE: 'auto-continue',
    SCOPE_CHANGED: 'scope-changed',
    TOOLS: 'tools',
    STRUCTURED_OUTPUT: 'structured-output',
    MULTIMODAL: 'multimodal',
    WEB_SEARCH: 'web-search',
    MULTI_CHOICE: 'multi-choice',
    INVALID_ANCHOR: 'invalid-anchor',
    INVALID_PAYLOAD: 'invalid-payload',
});
const SOURCES = new Set(['custom', 'openai', 'openrouter', 'makersuite', 'vertexai']);
const TYPES = new Set(['normal', 'regenerate', 'swipe']);
const normalizeType = type => type || 'normal';
const isRequest = input => typeof Request === 'function' && input instanceof Request;

function isGeneratePost(input, init, origin) {
    const request = isRequest(input);
    if (String(init?.method ?? (request ? input.method : 'GET')).toUpperCase() !== 'POST') return false;
    if (input === GENERATE_PATH) return true;
    let url;
    try {
        if (typeof input === 'string' || request) url = new URL(request ? input.url : input, origin);
        else if (input instanceof URL) url = input;
    } catch {
        return false;
    }
    return url?.origin === origin && url.pathname === GENERATE_PATH;
}

export function logDiagnostic(level, message, details) {
    try {
        globalThis.console?.[level]?.('[st-short-reply-retry]', message, details);
    } catch {
        // Logging must not change generation behavior, even if a host overrides the console.
    }
}

export function modelId(ctx) {
    if (ctx?.mainApi !== 'openai') return '';
    try {
        return String(ctx.getChatCompletionModel?.() ?? '').trim();
    } catch {
        return '';
    }
}

function evaluateScope(ctx, settings) {
    if (settings.enabled !== true) return { reason: 'disabled' }; // Never reported to the panel.
    const model = modelId(ctx);
    if (!model) return { reason: SKIP_REASONS.NOT_CHAT_COMPLETION };
    if (!settings.models.includes(model)) return { reason: SKIP_REASONS.MODEL_NOT_ALLOWED };
    if (ctx.groupId) return { reason: SKIP_REASONS.GROUP_CHAT };
    const chatId = ctx.getCurrentChatId?.() ?? ctx.chatId;
    if (!chatId || ctx.characterId == null || !Array.isArray(ctx.chat)) return { reason: SKIP_REASONS.NO_CHAT };
    const api = ctx.chatCompletionSettings;
    if (!SOURCES.has(api?.chat_completion_source)) return { reason: SKIP_REASONS.UNSUPPORTED_SOURCE };
    if (ctx.onlineStatus === 'no_connection') return { reason: SKIP_REASONS.OFFLINE };
    if (ctx.powerUserSettings?.auto_swipe) return { reason: SKIP_REASONS.AUTO_SWIPE };
    const autoContinue = ctx.powerUserSettings?.auto_continue;
    if (autoContinue?.enabled && autoContinue.allow_chat_completions) return { reason: SKIP_REASONS.AUTO_CONTINUE };
    return {
        scope: {
            chat: ctx.chat, chatId, char: ctx.characterId, model,
            source: api.chat_completion_source, url: api.custom_url,
            proxy: api.reverse_proxy, stream: api.stream_openai, preset: api.preset_settings_openai,
        },
    };
}

function sameScope(left, right) {
    return !!left && !!right && Object.keys(left).every(key => left[key] === right[key]);
}

function snapshotAnchor(chat) {
    const anchor = chat.at(-1);
    if (!anchor || anchor.is_system) return null;
    return {
        anchor, chatLength: chat.length, anchorText: anchor.mes, anchorSwipeId: anchor.swipe_id,
        anchorSwipesLength: Array.isArray(anchor.swipes) ? anchor.swipes.length : null,
    };
}

function sameAnchor(chat, snapshot) {
    const { anchor } = snapshot;
    return chat.length === snapshot.chatLength && chat.at(-1) === anchor && !anchor.is_system
        && anchor.mes === snapshot.anchorText && anchor.swipe_id === snapshot.anchorSwipeId
        && (Array.isArray(anchor.swipes) ? anchor.swipes.length : null) === snapshot.anchorSwipesLength;
}

function payloadSkipReason(payload, scope, currentScope) {
    if (!sameScope(scope, currentScope) || payload.model !== scope.model || payload.chat_completion_source !== scope.source) {
        return SKIP_REASONS.SCOPE_CHANGED;
    }
    if (payload.tools?.length || payload.tool_choice) return SKIP_REASONS.TOOLS;
    if (payload.json_schema || (payload.response_format != null && payload.response_format.type !== 'text')) {
        return SKIP_REASONS.STRUCTURED_OUTPUT;
    }
    const { modalities } = payload;
    if (payload.request_images) return SKIP_REASONS.MULTIMODAL;
    if (modalities != null) {
        if (!Array.isArray(modalities) && typeof modalities !== 'string') return SKIP_REASONS.INVALID_PAYLOAD;
        if (modalities.includes('audio') || modalities.includes('image')) return SKIP_REASONS.MULTIMODAL;
    }
    // SillyTavern sends the search flag for Custom as well, but its backend ignores it there.
    if (scope.source !== 'custom' && payload.enable_web_search) return SKIP_REASONS.WEB_SEARCH;
    try {
        if (Number(payload.n ?? 1) > 1) return SKIP_REASONS.MULTI_CHOICE;
    } catch {
        return SKIP_REASONS.INVALID_PAYLOAD;
    }
    return null;
}

export function installFetch(target = globalThis, createHandler) {
    const currentFetch = target.fetch;
    const desc = Object.getOwnPropertyDescriptor(target, 'fetch');
    const lwBaseKey = Symbol.for('lwbox.fetchBase');
    const lwComposedKey = Symbol.for('lwbox.fetch.composed');
    const baseFetch = target[lwBaseKey];
    const lwbox = typeof baseFetch === 'function' && (currentFetch?.[lwComposedKey]
        || target[lwComposedKey]
        || (typeof desc?.get === 'function' && typeof desc?.set === 'function'));
    // Keep lwbox outside the retry handler: its setter composes middleware around the new base.
    const handler = createHandler((lwbox ? baseFetch : currentFetch).bind(target));
    target.fetch = handler;
    return handler;
}

export function createIntegration({
    getContext, read, nativeFetch, report, wait,
    origin = globalThis.location?.origin || 'http://localhost',
    debug = (reason, context) => logDiagnostic('debug', '未接管本次聊天补全请求。', { reason, ...context }),
}) {
    let armed = null;
    let lastStartSkipped = false;
    let live = null;
    const getScope = (settings = read()) => evaluateScope(getContext(), settings).scope ?? null;
    const skip = reason => { report('skipped', 0, 0, reason); };
    const skipStart = reason => {
        lastStartSkipped = true;
        skip(reason);
    };

    function clearPending() {
        armed = null;
        lastStartSkipped = false;
    }

    function cancel() {
        clearPending();
        if (!live) return;
        const session = live;
        live = null;
        session.abort();
        report('cancelled', 0, 0);
    }

    function start(type, options, dryRun) {
        // A dry run or quiet generation can occur inside another generation.
        if (dryRun || type === 'quiet') return;
        cancel();
        const settings = read();
        if (settings.enabled !== true) return;
        if (options?.automatic_trigger) return skipStart(SKIP_REASONS.AUTOMATIC_TRIGGER);
        const kind = normalizeType(type);
        if (!TYPES.has(kind)) return skipStart(SKIP_REASONS.UNSUPPORTED_TYPE);
        const { scope, reason } = evaluateScope(getContext(), settings);
        if (!scope) return skipStart(reason);
        armed = { scope, kind, ready: false, snapshot: null };
    }

    function request(data) {
        if (!armed || data?.type === 'quiet') return;
        armed.ready = true;
        if (normalizeType(data?.type) === armed.kind) {
            // The host has prepared its swipe/turn. Retain this anchor, not the still-mutable prompt.
            armed.snapshot ??= snapshotAnchor(armed.scope.chat);
        }
    }

    function fetch(input, init) {
        if (!isGeneratePost(input, init, origin)) return nativeFetch(input, init);
        if (live) {
            if (read().enabled === true) debug('retry-in-progress');
            return nativeFetch(input, init);
        }
        // Never consume a Request's body or other one-shot streams just to inspect them.
        const body = init?.body;
        let payload;
        try {
            if (typeof body === 'string') payload = JSON.parse(body);
        } catch {
            // Invalid JSON is handled like any other uninspectable body.
        }
        if (payload?.type === 'quiet') return nativeFetch(input, init);

        const settings = read();
        const valid = Array.isArray(payload?.messages);
        if (!armed) {
            const alreadySkipped = lastStartSkipped;
            lastStartSkipped = false;
            if (settings.enabled === true) {
                // An unowned POST must not acquire a retry session or overwrite the panel.
                const reason = alreadySkipped ? 'start-already-skipped'
                    : valid ? 'no-generation' : SKIP_REASONS.INVALID_PAYLOAD;
                debug(reason);
            }
            return nativeFetch(input, init);
        }
        const kind = normalizeType(payload?.type);
        if (valid && kind !== armed.kind) {
            if (settings.enabled === true) {
                debug('generation-type-mismatch', { type: typeof kind === 'string' ? kind : '(invalid)', expected: armed.kind, ready: armed.ready });
            }
            return nativeFetch(input, init);
        }

        const { scope, snapshot: preparedAnchor } = armed;
        armed = null;
        if (settings.enabled !== true) return nativeFetch(input, init);
        const snapshot = preparedAnchor ?? snapshotAnchor(scope.chat);
        const reason = !valid ? SKIP_REASONS.INVALID_PAYLOAD
            : payloadSkipReason(payload, scope, getScope(settings)) ?? (snapshot ? null : SKIP_REASONS.INVALID_ANCHOR);
        if (reason) {
            skip(reason);
            return nativeFetch(input, init);
        }
        const isUnchanged = () => sameScope(scope, getScope()) && sameAnchor(scope.chat, snapshot);
        // Capture the body we validated so later changes to the caller's init cannot alter retries.
        return handle(input, { ...init, body }, payload.stream === true, scope.source, isUnchanged);
    }

    async function handle(input, init, stream, source, isUnchanged) {
        const controller = new AbortController();
        live = controller;
        const hostSignal = init.signal === undefined && isRequest(input) ? input.signal : init.signal;
        const abort = () => controller.abort();
        const isCurrent = () => live === controller && isUnchanged();
        try {
            if (hostSignal?.aborted) abort();
            else if (typeof hostSignal?.addEventListener === 'function') hostSignal.addEventListener('abort', abort, { once: true });
            return await fetchQualified(
                signal => nativeFetch(input, { ...init, signal, redirect: 'manual' }),
                { signal: controller.signal, isCurrent, stream, source, wait,
                    update: (...args) => { if (live === controller) report(...args); } },
            );
        } catch (error) {
            if (live === controller) report(error?.name === 'AbortError' ? 'cancelled' : 'failed', 0, 0);
            throw error;
        } finally {
            if (live === controller) live = null;
            if (typeof hostSignal?.removeEventListener === 'function') hostSignal.removeEventListener('abort', abort);
        }
    }

    return { start, request, fetch, cancel, end: clearPending };
}
