function uniqueModels(values) {
    return [...new Set(values.flatMap(value => {
        const model = typeof value === 'string' ? value.trim() : '';
        return model ? [model] : [];
    }))];
}

export function normalizeSettings(saved) {
    // An explicit empty list is intentional; do not restore the old ID.
    const models = uniqueModels(Array.isArray(saved?.models) ? saved.models : [saved?.model]);
    return { enabled: saved?.enabled === true && models.length > 0, models };
}

export function parseModelLines(text) {
    return typeof text === 'string' ? uniqueModels(text.split(/\r\n|[\r\n]/)) : [];
}
