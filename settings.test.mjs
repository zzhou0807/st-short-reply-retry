import test from 'node:test';
import assert from 'node:assert/strict';
import { normalizeSettings, parseModelLines } from './settings.mjs';

test('parseModelLines handles pasted CRLF IDs, trimming only the whole line', () => {
    const text = [
        '  openai/GPT-4.1:mini  ',
        'provider/model : preview 2',
        '  claude-3.7/sonnet  ',
    ].join('\r\n');

    assert.deepEqual(parseModelLines(text), [
        'openai/GPT-4.1:mini',
        'provider/model : preview 2',
        'claude-3.7/sonnet',
    ]);
});

test('parseModelLines preserves ID case, deduplicates exact matches, and keeps first occurrence order', () => {
    const text = [
        'z-model',
        'A-Model',
        'z-model',
        ' a-model ',
        'A-Model',
        'vendor:id.with-punctuation',
    ].join('\n');

    assert.deepEqual(parseModelLines(text), [
        'z-model',
        'A-Model',
        'a-model',
        'vendor:id.with-punctuation',
    ]);
});

test('parseModelLines drops empty and whitespace-only entries without splitting their contents', () => {
    const text = '\r\n  \r\n\t\nmodel-one\n   \nmodel-two extra words\n\n';

    assert.deepEqual(parseModelLines(text), [
        'model-one',
        'model-two extra words',
    ]);
});

test('parseModelLines returns no models for malformed text values', () => {
    for (const value of [undefined, null, 42, true, {}, []]) {
        assert.deepEqual(parseModelLines(value), []);
    }
});

test('normalizeSettings migrates the legacy scalar model field', () => {
    assert.deepEqual(
        normalizeSettings({
            enabled: true,
            model: '  openai/GPT-4.1:mini  ',
        }),
        {
            enabled: true,
            models: ['openai/GPT-4.1:mini'],
        },
    );
});

test('normalizeSettings treats a non-array models value as legacy settings', () => {
    assert.deepEqual(
        normalizeSettings({
            enabled: true,
            model: ' legacy-model ',
            models: 'not-an-array',
        }),
        {
            enabled: true,
            models: ['legacy-model'],
        },
    );
});

test('normalizeSettings preserves a valid model list while disabled', () => {
    assert.deepEqual(
        normalizeSettings({
            enabled: false,
            models: ['  claude-3.7/sonnet  ', 'GPT-4.1'],
        }),
        {
            enabled: false,
            models: ['claude-3.7/sonnet', 'GPT-4.1'],
        },
    );
});

test('normalizeSettings never falls back from an explicit empty array', () => {
    assert.deepEqual(
        normalizeSettings({
            enabled: true,
            model: 'legacy-model',
            models: [],
        }),
        {
            enabled: false,
            models: [],
        },
    );
});

test('normalizeSettings trims, validates, and deduplicates model arrays exactly', () => {
    assert.deepEqual(
        normalizeSettings({
            enabled: true,
            models: [
                '  Model-A  ',
                '',
                '   ',
                null,
                42,
                false,
                {},
                [],
                'model-a',
                'Model-A',
                ' vendor/model : preview 2 ',
            ],
        }),
        {
            enabled: true,
            models: [
                'Model-A',
                'model-a',
                'vendor/model : preview 2',
            ],
        },
    );
});

test('normalizeSettings enables only for the boolean true and at least one valid model', () => {
    for (const enabled of [false, 'true', 1, {}, null, undefined]) {
        assert.deepEqual(
            normalizeSettings({ enabled, models: ['valid-model'] }),
            { enabled: false, models: ['valid-model'] },
        );
    }

    assert.deepEqual(
        normalizeSettings({ enabled: true, models: ['valid-model'] }),
        { enabled: true, models: ['valid-model'] },
    );
    assert.deepEqual(
        normalizeSettings({ enabled: 'true', model: 'legacy-model' }),
        { enabled: false, models: ['legacy-model'] },
    );
});

test('normalizeSettings disables malformed or model-less settings while preserving an empty list', () => {
    for (const saved of [
        undefined,
        null,
        false,
        42,
        {},
        { enabled: true },
        { enabled: true, models: ['', '   ', null, 7] },
    ]) {
        assert.deepEqual(normalizeSettings(saved), {
            enabled: false,
            models: [],
        });
    }
});
