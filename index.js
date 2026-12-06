import { createIntegration, installFetch, modelId, SKIP_REASONS } from './integration.mjs';
import { mountPanel } from './panel.js';
import { MAX_RETRIES, MIN_CHARACTERS } from './retry-core.mjs';
import { normalizeSettings } from './settings.mjs';

const KEY = 'st-short-reply-retry';
const context = () => globalThis.SillyTavern?.getContext?.();
const SKIP_MESSAGES = {
    [SKIP_REASONS.UNSUPPORTED_TYPE]: '不支持当前生成方式。',
    [SKIP_REASONS.NOT_CHAT_COMPLETION]: '未使用聊天补全，或未读到当前模型。',
    [SKIP_REASONS.MODEL_NOT_ALLOWED]: '当前模型不在白名单内。',
    [SKIP_REASONS.GROUP_CHAT]: '不支持群聊。',
    [SKIP_REASONS.NO_CHAT]: '请先打开有效的一对一聊天。',
    [SKIP_REASONS.UNSUPPORTED_SOURCE]: '不支持当前聊天补全来源。',
    [SKIP_REASONS.OFFLINE]: '酒馆未连接到聊天补全服务。',
    [SKIP_REASONS.AUTO_SWIPE]: '请先关闭酒馆内置的自动滑动（Auto-swipe）。',
    [SKIP_REASONS.AUTO_CONTINUE]: '请先关闭聊天补全的自动续写。',
    [SKIP_REASONS.SCOPE_CHANGED]: '聊天或连接设置已变化，或请求与当前模型、来源不一致。',
    [SKIP_REASONS.TOOLS]: '本次请求包含工具调用。',
    [SKIP_REASONS.STRUCTURED_OUTPUT]: '本次请求要求结构化输出。',
    [SKIP_REASONS.MULTIMODAL]: '本次请求要求生成图片或音频。',
    [SKIP_REASONS.WEB_SEARCH]: '当前来源启用了网页搜索。',
    [SKIP_REASONS.MULTI_CHOICE]: '本次请求要求生成多条候选回复。',
    [SKIP_REASONS.INVALID_ANCHOR]: '聊天为空，或最后一条是系统消息。',
    [SKIP_REASONS.INVALID_PAYLOAD]: '本次请求缺少有效的消息列表，或无法序列化。',
};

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

    installFetch(globalThis, nativeFetch => {
        integration = createIntegration({
            getContext: context, read, nativeFetch,
            report(stage, attempt, _count, detail) {
                if (stage === 'skipped') {
                    const reason = SKIP_MESSAGES[detail] ?? '本次生成不符合后台重试条件。';
                    panel.report(`已跳过本次重试：${reason}`, false);
                    return;
                }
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
        return integration.fetch;
    });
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
