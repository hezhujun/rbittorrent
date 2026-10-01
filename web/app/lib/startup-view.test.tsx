import { expect, it } from 'vitest';
import { renderToStaticMarkup } from 'react-dom/server';
import { StartupNotice } from '../components/startup-provider';
import { AddTorrentForm } from '../components/add-torrent-form';
import { translate } from './i18n';

it('shows recovery progress and processed-count wording without an offline warning', () => {
  const html = renderToStaticMarkup(<StartupNotice state={{ unavailable: false, snapshot: { phase: 'recovering', total: 3, completed: 1, failed: 0, currentTaskId: 'x', queuedTaskIds: ['y'] } }} />);
  expect(html).toContain('Service online · recovering tasks');
  expect(html).toContain('1 / 3 processed');
  expect(html).not.toContain('Service offline');
});
it('hides the banner for a legacy backend and retains recovery errors after ready', () => {
  expect(renderToStaticMarkup(<StartupNotice state={{ unavailable: false, snapshot: null }} />)).toBe('');
  expect(renderToStaticMarkup(<StartupNotice state={{ unavailable: false, snapshot: { phase: 'ready', total: 1, completed: 1, failed: 1, currentTaskId: null, queuedTaskIds: [] } }} />)).toContain('Recovery finished with errors');
});
it('disables add submission while startup is unknown but leaves source entry editable', () => {
  const html = renderToStaticMarkup(<AddTorrentForm onAdded={() => {}} onSubmissionPendingChange={() => {}} />);
  expect(html).toMatch(/<button[^>]*disabled=""[^>]*>Add torrent/);
  expect(html).not.toMatch(/<input[^>]*type="text"[^>]*disabled/);
});
it('provides Chinese recovery labels and progress', () => {
  expect(translate('zh-CN', 'Restoring task')).toBe('正在恢复');
  expect(translate('zh-CN', 'Waiting for recovery')).toBe('等待恢复');
  expect(translate('zh-CN', 'Recovery plan: {completed} / {total} processed · {failed} failed', { completed: 1, total: 3, failed: 0 })).toBe('恢复计划：已处理 1 / 3 项 · 0 项失败');
});
