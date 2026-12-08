import { MAX_RETRIES, MIN_CHARACTERS } from './retry-core.mjs';
import { parseModelLines } from './settings.mjs';

export const VERSION = '1.5.0';

export function mountPanel({ read, save, currentModel, cancel }) {
    const host = document.getElementById('extensions_settings');
    if (!host || document.getElementById('st-short-reply-retry')) return null;

    const panel = document.createElement('details');
    panel.id = 'st-short-reply-retry';
    panel.className = 'marginBot10';
    // Static markup only: chat, model, and runtime values never enter HTML.
    panel.innerHTML = `
        <summary><b>短回复自动重试 v${VERSION}</b></summary>
        <label class="checkbox_label"><input type="checkbox" data-retry-enabled> 启用（仅对白名单内的模型生效）</label>
        <ul data-retry-models aria-label="模型白名单" hidden></ul>
        <label>添加模型 ID（每行一个）<textarea class="text_pole" rows="3" data-retry-model spellcheck="false"></textarea></label>
        <div class="flex-container">
            <button class="menu_button" type="button" data-retry-add>添加上面的模型 ID</button>
            <button class="menu_button" type="button" data-retry-capture>添加当前模型</button>
            <button class="menu_button" type="button" data-retry-stop disabled>取消本轮生成</button>
        </div>
        <small>任何错误、断流、空回复或不足 ${MIN_CHARACTERS} 字都会在后台重试，最多额外 ${MAX_RETRIES} 次；只显示成功结果。每次请求都可能计费。</small>
        <div role="status" aria-live="polite" data-retry-status></div>`;
    const enabled = panel.querySelector('[data-retry-enabled]');
    const list = panel.querySelector('[data-retry-models]');
    const model = panel.querySelector('[data-retry-model]');
    const add = panel.querySelector('[data-retry-add]');
    const capture = panel.querySelector('[data-retry-capture]');
    const stop = panel.querySelector('[data-retry-stop]');
    const status = panel.querySelector('[data-retry-status]');
    function sync(message) {
        const settings = read();
        enabled.checked = settings.enabled;
        list.replaceChildren();
        list.hidden = settings.models.length === 0;
        for (const id of settings.models) {
            const item = document.createElement('li');
            const name = document.createElement('code');
            name.textContent = id;
            name.style.overflowWrap = 'anywhere';
            const remove = document.createElement('button');
            remove.type = 'button';
            remove.className = 'menu_button';
            remove.textContent = '移除';
            remove.setAttribute('aria-label', `移除模型 ${id}`);
            remove.addEventListener('click', () => {
                const previous = read();
                const models = previous.models.filter(entry => entry !== id);
                save({ enabled: previous.enabled && models.length > 0, models });
                sync(models.length ? `已移除；白名单剩 ${models.length} 个模型。` : '已移除最后一个模型，扩展已停用。');
                model.focus();
            });
            item.append(name, ' ', remove);
            list.append(item);
        }
        status.textContent = message ?? (settings.enabled
            ? `已启用；只会重试白名单内 ${settings.models.length} 个模型的一对一聊天回复。`
            : '未启用；添加要重试的模型后，勾选启用。');
    }
    enabled.addEventListener('change', () => {
        const settings = read();
        if (enabled.checked && !settings.models.length) {
            sync('请先添加至少一个模型。');
            return;
        }
        save({ ...settings, enabled: enabled.checked });
        sync();
    });
    function addModels(ids) {
        const settings = read();
        const models = [...new Set([...settings.models, ...ids])];
        const added = models.length - settings.models.length;
        if (!added) return sync('这些模型已在白名单内。');
        save({ enabled: settings.enabled, models });
        sync(`已添加 ${added} 个模型；当前共 ${models.length} 个。${settings.enabled ? '' : '需要勾选启用。'}`);
    }
    add.addEventListener('click', () => {
        const ids = parseModelLines(model.value);
        if (!ids.length) return sync('请填写要添加的模型 ID，每行一个。');
        addModels(ids);
        model.value = '';
    });
    capture.addEventListener('click', () => {
        const selected = currentModel();
        if (!selected) return sync('没有读到当前聊天补全模型，请确认 API 类型后重试。');
        addModels([selected]);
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
