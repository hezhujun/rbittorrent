type ModernWriter = (text: string) => Promise<void>;
type LegacyWriter = (text: string) => boolean;

export async function copyText(
  text: string,
  modernWriter: ModernWriter | undefined = browserClipboardWriter(),
  legacyWriter: LegacyWriter = legacyCopyText,
): Promise<void> {
  if (modernWriter !== undefined) {
    try {
      await modernWriter(text);
      return;
    } catch {
      // HTTP LAN pages commonly need the legacy selection-based fallback.
    }
  }
  if (!legacyWriter(text)) throw new Error('Clipboard write failed');
}

function browserClipboardWriter(): ModernWriter | undefined {
  if (typeof navigator === 'undefined' || navigator.clipboard === undefined) return undefined;
  return text => navigator.clipboard.writeText(text);
}

function legacyCopyText(text: string): boolean {
  if (typeof document === 'undefined') return false;
  const field = document.createElement('textarea');
  field.value = text;
  field.readOnly = true;
  field.style.position = 'fixed';
  field.style.opacity = '0';
  field.style.pointerEvents = 'none';
  document.body.appendChild(field);
  field.select();
  field.setSelectionRange(0, field.value.length);
  try {
    return document.execCommand('copy');
  } finally {
    field.remove();
  }
}
