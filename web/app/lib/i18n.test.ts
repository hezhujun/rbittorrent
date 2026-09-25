import { describe, expect, it } from 'vitest';
import { readFileSync, readdirSync } from 'node:fs';
import { resolve } from 'node:path';
import ts from 'typescript';
import { DEFAULT_LOCALE, LANGUAGE_STORAGE_KEY, normalizeLocale, readLocale, translate, writeLocale } from './i18n';
import { zhCN } from './messages/zh-CN';
import { formatEta } from './torrents';

describe('language preferences', () => {
  it('uses English for absent, corrupt or unsupported preferences', () => {
    for (const value of [null, undefined, '', 'fr', 'zh', '{}', 1]) expect(normalizeLocale(value)).toBe('en');
    expect(normalizeLocale('zh-CN')).toBe('zh-CN');
    expect(DEFAULT_LOCALE).toBe('en');
  });
  it('persists independently of backend credentials and restores across page loads', () => {
    const data = new Map([['rbittorrent:auth', 'keep-this'], ['rbittorrent:backend', 'backend-a']]);
    const storage = { getItem: (key: string) => data.get(key) ?? null, setItem: (key: string, value: string) => { data.set(key, value); } };
    writeLocale(storage, 'zh-CN');
    expect(data.get(LANGUAGE_STORAGE_KEY)).toBe('zh-CN');
    expect(readLocale(storage)).toBe('zh-CN');
    data.set('rbittorrent:backend', 'backend-b');
    expect(readLocale(storage)).toBe('zh-CN');
    expect(data.get('rbittorrent:auth')).toBe('keep-this');
    writeLocale(storage, 'en');
    expect(readLocale(storage)).toBe('en');
  });
  it('reads safely but reports persistence failures to the selector', () => {
    expect(readLocale({ getItem() { throw new Error('blocked'); } })).toBe('en');
    expect(() => writeLocale({ setItem() { throw new Error('blocked'); } }, 'zh-CN')).toThrow('blocked');
  });
});

describe('translations', () => {
  it('switches stored messages at render time without altering user values', () => {
    const message = { key: 'Added {name} to downloads', values: { name: 'Settings <file>.torrent' } };
    expect(translate('zh-CN', message)).toBe('已将 Settings <file>.torrent 添加到下载');
    expect(translate('en', message)).toBe('Added Settings <file>.torrent to downloads');
    for (const value of ['unrecognized remote diagnostic', '__proto__', 'constructor', 'toString']) {
      expect(translate('zh-CN', value)).toBe(value);
    }
    expect(translate('zh-CN', 'Could not add torrent (503)')).toBe('无法添加任务 (503)');
    expect(translate('zh-CN', 'Settings update failed: 500')).toBe('设置更新失败: 500');
  });
  it('translates nested settings notices and preserves placeholder sets', () => {
    expect(translate('zh-CN', { key: '{resume}', values: { resume: { key: 'Tasks will remain stopped when the service starts.' } } })).toBe('服务启动时任务将保持停止。');
    const params = (value: string) => [...value.matchAll(/\{([a-zA-Z][a-zA-Z0-9]*)\}/g)].map(match => match[1]).sort();
    for (const [key, value] of Object.entries(zhCN)) {
      expect(value.trim(), key).not.toBe('');
      expect(params(value), key).toEqual(params(key));
      expect(translate('en', key), key).toBe(key);
    }
  });
  it('localizes completion and ETA units while retaining existing English output', () => {
    expect(formatEta(0, 'zh-CN')).toBe('已完成');
    expect(formatEta(65, 'zh-CN')).toBe('1分钟 5秒');
    expect(formatEta(3660, 'zh-CN')).toBe('1小时 1分钟');
    expect(formatEta(90000, 'zh-CN')).toBe('1天 1小时');
    expect(formatEta(65)).toBe('1m 5s');
    expect(formatEta(null, 'zh-CN')).toBe('—');
  });
  it('has Chinese copy for every literal translation key in the UI', () => {
    const directory = resolve(import.meta.dirname, '../components');
    const missing = new Set<string>();
    for (const filename of readdirSync(directory).filter(name => name.endsWith('.tsx'))) {
      const source = ts.createSourceFile(filename, readFileSync(resolve(directory, filename), 'utf8'), ts.ScriptTarget.Latest, true, ts.ScriptKind.TSX);
      const check = (node: ts.Node): void => {
        if (ts.isCallExpression(node) && ts.isIdentifier(node.expression) && node.expression.text === 't') {
          const key = node.arguments[0];
          if (key && ts.isStringLiteral(key) && !(key.text in zhCN)) missing.add(key.text);
        }
        ts.forEachChild(node, check);
      };
      check(source);
    }
    expect([...missing]).toEqual([]);
  });
});
