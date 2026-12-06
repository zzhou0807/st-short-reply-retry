import { fetchQualified } from './buffered-response.mjs';

export const GENERATE_PATH = '/api/backends/chat-completions/generate';
export const SKIP_REASONS = Object.freeze({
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
const TICKET_TTL = 5000;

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

export function installFetch(target = globalThis, createHandler) {
    const currentFetch = target.fetch;
    const desc = Object.getOwnPropertyDescriptor(target, 'fetch');
    const lwBaseKey = Symbol.for('lwbox.fetchBase');
    const lwComposedKey = Symbol.for('lwbox.fetch.composed');
    const baseFetch = target[lwBaseKey];
    const lwbox = typeof baseFetch === 'function' && (currentFetch?.[lwComposedKey]
        || (typeof desc?.get === 'function' && typeof desc?.set === 'function'));
    // Keep lwbox outside the retry handler: its setter composes middleware around the new base.
    const handler = createHandler((lwbox ? baseFetch : currentFetch).bind(target));
    target.fetch = handler;
    return handler;
}

export function createIntegration({ getContext, read, nativeFetch, report, wait, now = () => performance.now() }) {
    let armed = null;
    let ticket = null;
    let live = null;
    const getScope = (settings = read()) => evaluateScope(getContext(), settings).scope ?? null;
    const skip = reason => { report('skipped', 0, 0, reason); };

    function clearPending() {
        armed = null;
        ticket = null;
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
        // Built-in background requests have a distinct type, and never own a ticket.
        if (dryRun || type === 'quiet') return;
        cancel();
        // An automatic trigger can share a foreground type, so clear any older ticket first.
        if (options?.automatic_trigger) return;
        const settings = read();
        if (settings.enabled !== true) return;
        const kind = type ?? 'normal';
        if (!TYPES.has(kind)) return skip(SKIP_REASONS.UNSUPPORTED_TYPE);
        const { scope, reason } = evaluateScope(getContext(), settings);
        if (!scope) return skip(reason);
        armed = { scope, kind };
    }

    function request(data) {
        if (!armed || ((data?.type ?? 'normal') !== armed.kind)) return;
        const { scope } = armed;
        clearPending();
        const settings = read();
        if (settings.enabled !== true) return;
        if (!Array.isArray(data?.messages)) return skip(SKIP_REASONS.INVALID_PAYLOAD);
        if (!sameScope(scope, getScope(settings)) || data.model !== scope.model || data.chat_completion_source !== scope.source) {
            return skip(SKIP_REASONS.SCOPE_CHANGED);
        }
        if (data.tools?.length || data.tool_choice) return skip(SKIP_REASONS.TOOLS);
        if (data.json_schema || (data.response_format != null && data.response_format.type !== 'text')) {
            return skip(SKIP_REASONS.STRUCTURED_OUTPUT);
        }
        if (data.request_images || data.modalities?.includes?.('audio') || data.modalities?.includes?.('image')) {
            return skip(SKIP_REASONS.MULTIMODAL);
        }
        // SillyTavern sends the search flag for Custom as well, but its backend ignores it there.
        if (data.chat_completion_source !== 'custom' && data.enable_web_search) return skip(SKIP_REASONS.WEB_SEARCH);
        if (Number(data.n ?? 1) > 1) return skip(SKIP_REASONS.MULTI_CHOICE);
        const anchor = scope.chat.at(-1);
        if (!anchor || anchor.is_system) return skip(SKIP_REASONS.INVALID_ANCHOR);
        const snapshot = {
            anchor, chatLength: scope.chat.length, anchorText: anchor.mes, anchorSwipeId: anchor.swipe_id,
            anchorSwipesLength: Array.isArray(anchor.swipes) ? anchor.swipes.length : null,
        };
        let body;
        try {
            body = JSON.stringify(data);
        } catch {
            return skip(SKIP_REASONS.INVALID_PAYLOAD);
        }
        if (typeof body !== 'string') return skip(SKIP_REASONS.INVALID_PAYLOAD);
        ticket = { scope, ...snapshot, body, stream: data.stream === true, expires: now() + TICKET_TTL };
    }

    function fetch(input, init) {
        // Only the exact same-origin POST and body just prepared by SillyTavern's sendOpenAIRequest.
        // Requests from other extensions, alternate URLs, or mismatched bodies are untouched.
        if (ticket && now() > ticket.expires) ticket = null;
        if (!ticket || live || input !== GENERATE_PATH || String(init?.method).toUpperCase() !== 'POST'
            || init.body !== ticket.body || !init.signal?.addEventListener) return nativeFetch(input, init);
        const selected = ticket;
        ticket = null;
        const isUnchanged = () => sameScope(selected.scope, getScope())
            && selected.scope.chat.length === selected.chatLength
            && selected.scope.chat.at(-1) === selected.anchor
            && selected.anchor.mes === selected.anchorText
            && selected.anchor.swipe_id === selected.anchorSwipeId
            && (Array.isArray(selected.anchor.swipes) ? selected.anchor.swipes.length : null) === selected.anchorSwipesLength;
        // If a matched request loses its scope during preparation, do not leak a candidate by falling back.
        if (!isUnchanged()) return Promise.reject(new DOMException('Generation context changed', 'AbortError'));
        return handle(input, init, selected, isUnchanged);
    }

    async function handle(input, init, selected, isUnchanged) {
        const controller = new AbortController();
        live = controller;
        const source = init.signal;
        const abort = () => controller.abort();
        if (source.aborted) abort();
        else source.addEventListener('abort', abort, { once: true });
        const isCurrent = () => live === controller && isUnchanged();
        try {
            return await fetchQualified(
                signal => nativeFetch(input, { ...init, signal, redirect: 'manual' }),
                { signal: controller.signal, isCurrent, stream: selected.stream, source: selected.scope.source, wait,
                    update: (...args) => { if (live === controller) report(...args); } },
            );
        } catch (error) {
            if (live === controller) report(error?.name === 'AbortError' ? 'cancelled' : 'failed', 0, 0);
            throw error;
        } finally {
            source.removeEventListener('abort', abort);
            if (live === controller) live = null;
        }
    }

    return { start, request, fetch, cancel, end: clearPending };
}
