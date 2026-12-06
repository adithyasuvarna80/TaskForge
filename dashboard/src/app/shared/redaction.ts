const SENSITIVE_KEY_PATTERN =
  /(password|secret|token|api[-_]?key|authorization|cookie|private[-_]?key|key[-_]?hash|signature|credential)/i;

export function redactSensitiveFields(value: unknown): unknown {
  if (Array.isArray(value)) {
    return value.map((item) => redactSensitiveFields(item));
  }
  if (value !== null && typeof value === 'object') {
    const out: Record<string, unknown> = {};
    for (const [key, entry] of Object.entries(value as Record<string, unknown>)) {
      if (SENSITIVE_KEY_PATTERN.test(key)) {
        out[key] = '[REDACTED]';
      } else if (key.toLowerCase() === 'headers' && entry && typeof entry === 'object') {
        out[key] = redactHeaders(entry as Record<string, unknown>);
      } else {
        out[key] = redactSensitiveFields(entry);
      }
    }
    return out;
  }
  return value;
}

function redactHeaders(headers: Record<string, unknown>): Record<string, unknown> {
  const out: Record<string, unknown> = {};
  for (const [k, v] of Object.entries(headers)) {
    out[k] = SENSITIVE_KEY_PATTERN.test(k) ? '[REDACTED]' : redactSensitiveFields(v);
  }
  return out;
}
