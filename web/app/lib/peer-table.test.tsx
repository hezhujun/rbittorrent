import React from 'react';
import { renderToStaticMarkup } from 'react-dom/server';
import { expect, it } from 'vitest';
import { PeerTable } from '../components/peer-table';
it('renders telemetry and escapes client supplied text', () => {
  const html = renderToStaticMarkup(<PeerTable peers={[{ address: '[::1]:6881', peerId: '00', client: '<script>bad</script>', availablePieces: 1, totalPieces: 2, downloadBytesPerSecond: 1024, downloadedBytes: 2048, sessionId: 8, direction: 'inbound', transport: 'utp' }]} />);
  expect(html).toContain('50%');
  expect(html).toContain('Incoming');
  expect(html).toContain('aria-sort="descending"');
  expect(html).toContain('&lt;script&gt;bad&lt;/script&gt;');
  expect(html).not.toContain('<script>bad');
  expect(html).toContain('Peer chokes us');
});
it('renders explicit empty state', () => {
  expect(renderToStaticMarkup(<PeerTable peers={[]} />)).toContain('No connected peers');
});
