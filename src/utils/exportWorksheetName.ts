/** Excel's 31-character limit is measured in UTF-16 units. Never split a surrogate pair. */
function shorten(name: string, limit: number): string {
  let result = '';
  for (const character of name) {
    if (result.length + character.length > limit) break;
    result += character;
  }
  // Truncation can expose an apostrophe that was originally inside the name.
  return result.replace(/[\s']+$/, '');
}

/** Change only the tab label; the original business name belongs in the sheet's visible title. */
export function exportWorksheetName(name: string, unavailableNames: readonly string[] = []): string {
  const cleaned = name
    .replace(/[\u0000-\u001f\u007f-\u009f\uFFFE\uFFFF*?:/\\[\]]/g, ' ')
    .replace(/[\uD800-\uDFFF]/gu, '')
    .replace(/\s+/g, ' ').replace(/^[\s']+|[\s']+$/g, '');
  const base = cleaned || 'Export';
  const unavailable = new Set(['history', ...unavailableNames.map(value => value.toLowerCase())]);
  let candidate = shorten(base, 31);
  for (let index = 2; unavailable.has(candidate.toLowerCase()); index++) {
    const suffix = ` (${index})`;
    candidate = shorten(base, 31 - suffix.length) + suffix;
  }
  return candidate;
}
