import { createIntegration, modelId } from './integration.mjs';
import { mountPanel } from './panel.js';
import { MAX_RETRIES, MIN_CHARACTERS } from './retry-core.mjs';
import { normalizeSettings } from './settings.mjs';

const KEY = 'st-short-reply-retry';
const context = () => globalThis.SillyTavern?.getContext?.();

function init() {
    const ctx = context();
    if (!ctx?.extensionSettings || document.getElementById(KEY)) return;
    const read = () => normalizeSettings(context().extensionSettings[KEY]);
    const { eventSource, eventTypes } = ctx;
    const required = ['GENERATION_STARTED', 'CHAT_COMPLETION_SETTINGS_READY', 'GENERATION_ENDED', 'GENERATION_STOPPED', 'CHAT_CHANGED'];
    const supported = typeof globalThis.fetch === 'function' && typeof AbortSignal.prototype.throwIfAborted === 'function'
        && typeof ctx.getChatCompletionModel === 'function' && required.every(event => !!eventTypes?.[event]);
    let integration;
    const panel = mountPanel({
        read,
        save(settings) {
            integration?.cancel();
            context().extensionSettings[KEY] = normalizeSettings(settings);
            context().saveSettingsDebounced();
        },
        currentModel: () => modelId(context()),
        cancel: () => integration?.cancel(),
    });
    if (!panel) return;
    if (!supported) return panel.report('当前酒馆版本缺少所需的生成接口；扩展不会发起重试。');

    integration = createIntegration({
        getContext: context, read, nativeFetch: globalThis.fetch.bind(globalThis),
        report(stage, attempt) {
            const message = {
                waiting: `上次请求失败或正文不足，等待后台重试 ${attempt}/${MAX_RETRIES}。`,
                reading: attempt ? `后台重试 ${attempt}/${MAX_RETRIES}，成功前不显示正文。` : '正在等待完整回复…',
                success: `已取得完整且不少于 ${MIN_CHARACTERS} 字的回复。`,
                limit: `已达 ${MAX_RETRIES} 次重试上限，没有显示任何候选回复。`,
                failed: '后台重试已停止，请查看酒馆的错误提示。',
                cancelled: '已取消本轮后台重试。',
            }[stage];
            panel.report(message, stage === 'waiting' || stage === 'reading');
        },
    });
    globalThis.fetch = integration.fetch;
    eventSource.on(eventTypes.GENERATION_STARTED, integration.start);
    const listenLast = eventSource.makeLast ?? eventSource.on;
    listenLast.call(eventSource, eventTypes.CHAT_COMPLETION_SETTINGS_READY, integration.request);
    eventSource.on(eventTypes.GENERATION_ENDED, integration.end);
    eventSource.on(eventTypes.GENERATION_STOPPED, () => integration.cancel());
    eventSource.on(eventTypes.CHAT_CHANGED, () => integration.cancel());
    globalThis.addEventListener('pagehide', () => integration.cancel());
}

if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', init, { once: true });
else init();
