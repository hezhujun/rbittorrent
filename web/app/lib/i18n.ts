import { zhCN } from './messages/zh-CN';

export type Locale = 'en' | 'zh-CN';
export type Message = string | { key: string; values?: Record<string, string | number | MessageObject> };
type MessageObject = Exclude<Message, string>;
export const LANGUAGE_STORAGE_KEY = 'rbittorrent:language';
export const DEFAULT_LOCALE: Locale = 'en';

function chinese(key: string): string | undefined {
  return Object.hasOwn(zhCN, key) ? zhCN[key as keyof typeof zhCN] : undefined;
}

export function normalizeLocale(value: unknown): Locale {
  return value === 'zh-CN' ? 'zh-CN' : DEFAULT_LOCALE;
}

// Translate only application copy. User filenames, URLs and unknown server
// diagnostics are never used as message keys by the view.
export function translate(locale: Locale, message: Message, values?: MessageObject['values']): string {
  const key = typeof message === 'string' ? message : message.key;
  const params = typeof message === 'string' ? values : message.values;
  let template = locale === 'zh-CN' ? chinese(key) ?? key : key;
  if (locale === 'zh-CN' && template === key) {
    // Local HTTP helpers append status codes; retain the code for diagnostics.
    const status = /^(.*?)( \(\d{3}\)|: \d{3})$/.exec(key);
    if (status) template = (chinese(status[1]) ?? status[1]) + status[2];
  }
  return template.replace(/\{([a-zA-Z][a-zA-Z0-9]*)\}/g, (placeholder, name: string) => {
    const value = params?.[name];
    return value === undefined ? placeholder : typeof value === 'object' ? translate(locale, value) : String(value);
  });
}

export function readLocale(storage: Pick<Storage, 'getItem'>): Locale {
  try { return normalizeLocale(storage.getItem(LANGUAGE_STORAGE_KEY)); }
  catch { return DEFAULT_LOCALE; }
}

export function writeLocale(storage: Pick<Storage, 'setItem'>, locale: Locale): void {
  storage.setItem(LANGUAGE_STORAGE_KEY, normalizeLocale(locale));
}
