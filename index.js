import * as script from '../../../../script.js';
import { createIntegration, modelId } from './integration.mjs';
import { mountPanel } from './panel.js';
import { MAX_RETRIES, MIN_CHARACTERS } from './retry-core.mjs';

const NAME = '短回复自动重试';
const KEY = 'st-short-reply-retry';
const context = () => globalThis.SillyTavern?.getContext?.();

function init() {
    const ctx = context();
    if (!ctx?.extensionSettings || document.getElementById(KEY)) return;
    const read = () => {
        const saved = context().extensionSettings[KEY];
        return { enabled: saved?.enabled === true, model: typeof saved?.model === 'string' ? saved.model : '' };
    };
    const { eventSource, eventTypes } = ctx;
    const required = ['GENERATION_STARTED', 'CHAT_COMPLETION_SETTINGS_READY', 'GENERATION_ENDED', 'GENERATION_STOPPED', 'CHAT_CHANGED'];
    const supported = typeof script.setSendButtonState === 'function' && typeof ctx.generate === 'function'
        && typeof ctx.getChatCompletionModel === 'function' && required.every(event => !!eventTypes?.[event]);
    let integration;
    const panel = mountPanel({
        read,
        save(settings) {
            integration?.cancel();
            context().extensionSettings[KEY] = settings;
            context().saveSettingsDebounced();
        },
        currentModel: () => modelId(context()),
        cancel: () => integration?.cancel(),
    });
    if (!panel) return;
    if (!supported) return panel.report('当前酒馆版本缺少所需的生成接口；扩展不会发起重试。');

    function isBusy() {
        return script.is_send_press !== false || document.body.dataset.generating === 'true'
            || !!document.querySelector('#curEditTextarea, #chat .reasoning_edit_textarea');
    }
    integration = createIntegration({
        getContext: context, read, isBusy,
        async generate(stillOwn, ended) {
            // Match the native Regenerate button's lock. `regenerate` leaves the
            // input box, draft attachments, and the existing user turn intact.
            script.setSendButtonState(true);
            try {
                return await context().generate('regenerate', { automatic_trigger: true });
            } catch (error) {
                // Prompt/ping errors can exit before the host's normal cleanup.
                if (stillOwn() && !ended() && script.is_send_press) {
                    script.setSendButtonState(false);
                    context().activateSendButtons();
                }
                throw error;
            }
        },
        report(stage, attempt, count, running, detail) {
            const message = detail ?? {
                waiting: `正文 ${count} 字，稍后重试 ${attempt}/${MAX_RETRIES}。`,
                retrying: `正在重试 ${attempt}/${MAX_RETRIES}…`,
                success: `第 ${attempt} 次重试达到 ${MIN_CHARACTERS} 字，已停止。`,
                limit: `已达到 ${MAX_RETRIES} 次重试上限，不再发请求。`,
                'not-retried': '生成未安全完成，已停止自动重试。',
            }[stage];
            panel.report(message, running);
            if (stage === 'limit') globalThis.toastr?.warning(message, NAME);
        },
    });
    eventSource.on(eventTypes.GENERATION_STARTED, integration.start);
    eventSource.on(eventTypes.CHAT_COMPLETION_SETTINGS_READY, integration.request);
    eventSource.on(eventTypes.GENERATION_ENDED, integration.end);
    eventSource.on(eventTypes.GENERATION_STOPPED, () => integration.cancel());
    eventSource.on(eventTypes.CHAT_CHANGED, () => integration.cancel());
    for (const event of ['MESSAGE_EDITED', 'MESSAGE_UPDATED', 'MESSAGE_DELETED', 'MESSAGE_SWIPED', 'MESSAGE_SENT']) {
        if (eventTypes[event]) eventSource.on(eventTypes[event], integration.mutation);
    }
    globalThis.addEventListener('pagehide', () => integration.cancel());
}

if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', init, { once: true });
else init();
