import { countBody, runRetryLoop, MIN_CHARACTERS } from './retry-core.mjs';

export function modelId(ctx) {
    if (ctx.mainApi !== 'openai') return '';
    return String(ctx.getChatCompletionModel?.() ?? '').trim();
}

function scopeFor(ctx, settings) {
    const model = modelId(ctx);
    const chatId = ctx.getCurrentChatId?.() ?? ctx.chatId;
    const api = ctx.chatCompletionSettings;
    if (!settings.enabled || !model || !settings.models.includes(model) || !chatId
        || ctx.groupId || ctx.characterId == null || !Array.isArray(ctx.chat)
        || ctx.onlineStatus === 'no_connection' || ctx.powerUserSettings?.auto_swipe
        || (ctx.powerUserSettings?.auto_continue?.enabled && ctx.powerUserSettings.auto_continue.allow_chat_completions)) return null;
    return {
        chat: ctx.chat, chatId, char: ctx.characterId, model,
        source: api?.chat_completion_source, url: api?.custom_url,
        proxy: api?.reverse_proxy, stream: api?.stream_openai,
        preset: api?.preset_settings_openai,
    };
}

function sameScope(left, right) {
    return !!left && !!right && Object.keys(left).every(key => left[key] === right[key]);
}

function matchesAnchor(attempt, chat) {
    return attempt.anchor && chat[attempt.index] === attempt.anchor && attempt.anchor.mes === attempt.anchorText;
}

function observe(attempt, chat) {
    if (!matchesAnchor(attempt, chat)) return null;
    if (chat.length === attempt.index + 1) return { attempt, reply: null, count: 0 };
    if (chat.length !== attempt.index + 2) return null;
    const reply = chat.at(-1);
    if (!reply || reply.is_user !== false || reply.is_system || reply.extra?.tool_invocations?.length
        || reply.extra?.media?.length || reply.extra?.image || reply.extra?.file || reply.extra?.attachments?.length
        || (reply.swipes?.length ?? 0) > 1 || (reply.swipe_id ?? 0) > 0) return null;
    const text = reply.mes;
    return { attempt, reply, text, count: text === '...' ? 0 : countBody(text) };
}

function permanentError(error) {
    const status = Number(error?.status ?? error?.statusCode
        ?? /\b(?:status(?: code)?|HTTP)\s*[:=]?\s*(400|401|402|403|404|405|413|422)\b/i.exec(error?.message ?? '')?.[1]);
    return [400, 401, 402, 403, 404, 405, 413, 422].includes(status) || error?.name === 'AbortError';
}

export function createIntegration({ getContext, read, isBusy, generate, report, wait, defer = fn => setTimeout(fn, 0) }) {
    let active = null;
    let run = null;
    let launch = null;

    const getScope = () => scopeFor(getContext(), read());

    function cancel(message = '已取消本轮剩余重试。') {
        active = null;
        if (!run) return;
        run.abort();
        run = null;
        report('cancelled', 0, 0, false, message);
    }

    function start(type, options, dryRun) {
        if (dryRun) return;
        if (launch && launch.run === run && !launch.attempt && type === 'regenerate' && options?.automatic_trigger === true) {
            active = launch.attempt = { scope: launch.scope, before: launch.before };
            return;
        }
        // A different real generation (including internal continue or tools) supersedes our retry chain.
        cancel();
        if ((type != null && type !== 'normal' && type !== 'regenerate') || options?.automatic_trigger) return;
        const scope = getScope();
        if (scope) active = { scope };
    }

    function request(data) {
        if (!active) return;
        const attempt = active;
        if (attempt.anchor || !sameScope(attempt.scope, getScope()) || data?.model !== attempt.scope.model
            || data?.tools?.length || data?.json_schema || data?.response_format?.type === 'json_schema'
            || Number(data?.n ?? 1) > 1) {
            active = null;
            return;
        }
        const chat = attempt.scope.chat;
        const tail = chat.at(-1);
        if (!tail?.is_user || tail.is_system || (attempt.before && !matchesAnchor(attempt.before, chat))) {
            active = null;
            return;
        }
        attempt.index = chat.length - 1;
        attempt.anchor = tail;
        attempt.anchorText = tail.mes;
    }

    function end(length) {
        const attempt = active;
        if (!attempt?.anchor || length !== attempt.scope.chat.length) return;
        attempt.ended = true;
        if (launch?.attempt === attempt) return; // The retry's own promise settles after its host cleanup.
        // Streaming can hide the stop button before it finishes saving. Also give
        // GENERATION_STOPPED a chance to cancel before interpreting the result.
        defer(() => {
            if (active !== attempt) return;
            active = null;
            if (!sameScope(attempt.scope, getScope())) return;
            const result = observe(attempt, attempt.scope.chat);
            if (result && result.count < MIN_CHARACTERS) void begin(result);
        });
    }

    async function begin(initial) {
        const session = run = new AbortController();
        const scope = initial.attempt.scope;
        let finalReported = false;
        const isCurrent = result => {
            if (run !== session || !sameScope(scope, getScope()) || isBusy()) return false;
            const now = observe(result.attempt, scope.chat);
            return now && now.reply === result.reply && now.text === result.text;
        };
        try {
            await runRetryLoop(initial, {
                signal: session.signal, isCurrent, wait,
                update(stage, index, count) {
                    const running = stage === 'waiting' || stage === 'retrying';
                    finalReported = !running;
                    report(stage, index, count, running);
                },
                async retry(previous) {
                    const call = { run: session, scope, before: previous.attempt };
                    launch = call;
                    let fatal = false;
                    try {
                        await generate(() => launch === call && run === session && (!active || active === call.attempt),
                            () => !!call.attempt?.ended);
                    } catch (error) {
                        fatal = permanentError(error);
                    } finally {
                        if (launch === call) launch = null;
                        if (active === call.attempt) active = null;
                    }
                    const attempt = call.attempt;
                    if (fatal || run !== session || session.signal.aborted || !attempt?.ended
                        || !sameScope(scope, getScope()) || isBusy()) return null;
                    return observe(attempt, scope.chat);
                },
            });
        } catch {
            if (run === session) {
                report('not-retried', 0, 0, false);
                finalReported = true;
            }
        } finally {
            if (run === session) {
                run = null;
                if (!finalReported) report('cancelled', 0, 0, false, '聊天、模型或生成状态已变化，未继续重试。');
            }
        }
    }

    return { start, request, end, cancel, mutation: () => { if (run && !active && !launch) cancel(); } };
}
