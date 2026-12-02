import { fetchQualified } from './buffered-response.mjs';

export const GENERATE_PATH = '/api/backends/chat-completions/generate';
const SOURCES = new Set(['custom', 'openai', 'openrouter', 'makersuite', 'vertexai']);
const TICKET_TTL = 5000;

export function modelId(ctx) {
    if (ctx?.mainApi !== 'openai') return '';
    return String(ctx.getChatCompletionModel?.() ?? '').trim();
}

function scopeFor(ctx, settings) {
    const model = modelId(ctx);
    const chatId = ctx?.getCurrentChatId?.() ?? ctx?.chatId;
    const api = ctx?.chatCompletionSettings;
    if (!settings.enabled || !model || !settings.models.includes(model) || !chatId
        || !SOURCES.has(api?.chat_completion_source) || ctx.groupId || ctx.characterId == null
        || !Array.isArray(ctx.chat) || ctx.onlineStatus === 'no_connection' || ctx.powerUserSettings?.auto_swipe
        || (ctx.powerUserSettings?.auto_continue?.enabled && ctx.powerUserSettings.auto_continue.allow_chat_completions)) return null;
    return {
        chat: ctx.chat, chatId, char: ctx.characterId, model,
        source: api.chat_completion_source, url: api.custom_url,
        proxy: api.reverse_proxy, stream: api.stream_openai, preset: api.preset_settings_openai,
    };
}

function sameScope(left, right) {
    return !!left && !!right && Object.keys(left).every(key => left[key] === right[key]);
}

export function createIntegration({ getContext, read, nativeFetch, report, wait, now = () => performance.now() }) {
    let armed = null;
    let ticket = null;
    let live = null;
    const getScope = () => scopeFor(getContext(), read());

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
        const kind = type ?? 'normal';
        if (!['normal', 'regenerate'].includes(kind) || options?.automatic_trigger) return;
        const scope = getScope();
        if (scope) armed = { scope, kind };
    }

    function request(data) {
        if (!armed || ((data?.type ?? 'normal') !== armed.kind)) return;
        const { scope } = armed;
        clearPending();
        if (!sameScope(scope, getScope()) || data?.model !== scope.model || data?.chat_completion_source !== scope.source
            || !Array.isArray(data?.messages) || data.tools?.length || data.tool_choice || data.json_schema
            || (data.response_format?.type && data.response_format.type !== 'text')
            || data.request_images || data.modalities?.includes?.('audio') || data.modalities?.includes?.('image')
            || data.enable_web_search || Number(data.n ?? 1) > 1) return;
        const anchor = scope.chat.at(-1);
        if (!anchor?.is_user || anchor.is_system) return;
        try {
            ticket = { scope, anchor, anchorText: anchor.mes, chatLength: scope.chat.length,
                body: JSON.stringify(data), stream: data.stream === true, expires: now() + TICKET_TTL };
        } catch { /* The native caller can handle an invalid payload. */ }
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
            && selected.scope.chat.at(-1) === selected.anchor && selected.anchor.mes === selected.anchorText;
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
