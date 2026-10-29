import React from 'react';
import { renderToStaticMarkup } from 'react-dom/server';
import { expect, it } from 'vitest';
import { TrackerStatsView } from '../components/discovery-tracker-stats';

it('renders a reported zero and its source rather than an unknown result', () => {
  const html = renderToStaticMarkup(<TrackerStatsView loading={false} failed={false} stats={{ seeders: 0, leechers: 2, source: 'http://tracker.example', checkedAt: 10, retryAt: 310, status: 'ok' }} />);
  expect(html).toContain('<strong>0</strong>');
  expect(html).toContain('http://tracker.example');
  expect(html).toContain('Checked at');
  expect(html).not.toContain('Unknown');
});
it('renders failed and unavailable results as unknown with their reason', () => {
  const html = renderToStaticMarkup(<TrackerStatsView loading={false} failed={false} stats={{ seeders: null, leechers: null, source: null, checkedAt: null, retryAt: null, status: 'disabled' }} />);
  expect(html).toContain('<strong>Unknown</strong>');
  expect(html).toContain('Enable Public Tracker');
  expect(html).not.toContain('<strong>0</strong>');
  expect(renderToStaticMarkup(<TrackerStatsView loading={false} failed />)).toContain('Could not query Tracker statistics.');
});
