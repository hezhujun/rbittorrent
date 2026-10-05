import { defineConfig } from 'vitest/config';

export default defineConfig({
  // Unit tests use a fixed build identity, independent of checkout state.
  define: {
    __RBITTORRENT_WEB_BUILD__: JSON.stringify({ version: '0.0.0-test', commit: 'a'.repeat(40), dirty: true }),
  },
  test: {
    environment: 'node',
  },
});
