import { MAX_RETRIES, MIN_CHARACTERS } from './retry-core.mjs';

export function mountPanel({ read, save, currentModel, cancel }) {
    const host = document.getElementById('extensions_settings');
    if (!host || document.getElementById('st-short-reply-retry')) return null;

    const panel = document.createElement('details');
    panel.id = 'st-short-reply-retry';
    panel.className = 'marginBot10';
    // Static markup only: chat, model, and runtime values never enter HTML.
    panel.innerHTML = `
        <summary><b>短回复自动重试</b></summary>
        <label class="checkbox_label"><input type="checkbox" data-retry-enabled> 启用（只对下方模型生效）</label>
        <label>限定模型 ID<input class="text_pole" type="text" data-retry-model autocomplete="off" spellcheck="false"></label>
        <div class="flex-container">
            <button class="menu_button" type="button" data-retry-capture>使用当前模型</button>
            <button class="menu_button" type="button" data-retry-stop disabled>取消剩余重试</button>
        </div>
        <small>正文少于 ${MIN_CHARACTERS} 字时重试，额外请求最多 ${MAX_RETRIES} 次，可能计费。</small>
        <div role="status" aria-live="polite" data-retry-status></div>`;
    const enabled = panel.querySelector('[data-retry-enabled]');
    const model = panel.querySelector('[data-retry-model]');
    const capture = panel.querySelector('[data-retry-capture]');
    const stop = panel.querySelector('[data-retry-stop]');
    const status = panel.querySelector('[data-retry-status]');
    function sync(message) {
        const settings = read();
        enabled.checked = settings.enabled;
        model.value = settings.model;
        status.textContent = message ?? (settings.enabled && settings.model
            ? '已启用；只会重试所选模型的一对一聊天回复。'
            : '未启用；请先选择模型，再勾选启用。');
    }
    enabled.addEventListener('change', () => {
        if (enabled.checked && !model.value.trim()) {
            sync('请先填写模型 ID，或点击「使用当前模型」。');
            return;
        }
        save({ enabled: enabled.checked, model: model.value.trim() });
        sync();
    });
    model.addEventListener('change', () => {
        save({ enabled: enabled.checked && !!model.value.trim(), model: model.value.trim() });
        sync();
    });
    capture.addEventListener('click', () => {
        const selected = currentModel();
        if (!selected) return sync('没有读到当前聊天补全模型，请确认 API 类型后重试。');
        save({ enabled: false, model: selected });
        sync('已填入当前模型，需要勾选启用。');
    });
    stop.addEventListener('click', cancel);
    host.append(panel);
    sync();
    return {
        report(message, running = false) {
            stop.disabled = !running;
            status.textContent = message;
        },
    };
}
