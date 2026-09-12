import type { TorrentDetail } from './torrents';

const V1_HASH = /^[0-9a-f]{40}$/;
const V2_HASH = /^[0-9a-f]{64}$/;

export function torrentMagnetLink(torrent: TorrentDetail): string | undefined {
  const topics = exactTopics(torrent.protocol, torrent.id);
  if (topics === undefined) return undefined;
  const query = topics.map((topic) => `xt=${topic}`);
  if (torrent.name.length > 0) query.push(`dn=${encodeURIComponent(torrent.name)}`);
  for (const tracker of uniqueShareableTrackers(torrent.trackers)) {
    query.push(`tr=${encodeURIComponent(tracker)}`);
  }
  for (const peer of unique(torrent.peers.map(({ address }) => address))) {
    query.push(`x.pe=${encodeURIComponent(peer)}`);
  }
  return `magnet:?${query.join('&')}`;
}

function uniqueShareableTrackers(trackers: TorrentDetail['trackers']): string[] {
  return unique(
    trackers
      .filter(({ status }) => status === 'working')
      .map(({ url }) => shareableTracker(url))
      .filter((url): url is string => url !== undefined),
  );
}

function shareableTracker(value: string): string | undefined {
  try {
    const url = new URL(value);
    if (url.username !== '' || url.password !== '' || url.search !== '' || url.hash !== '') {
      return undefined;
    }
    if (url.protocol === 'udp:') {
      return url.port === '' ? undefined : value;
    }
    if (!['http:', 'https:'].includes(url.protocol) || url.pathname === '/') return undefined;
    return value;
  } catch {
    return undefined;
  }
}

function unique(values: string[]): string[] {
  return [...new Set(values)];
}

function exactTopics(protocol: TorrentDetail['protocol'], id: string): string[] | undefined {
  if (protocol === 'v1' && V1_HASH.test(id)) return [`urn:btih:${id}`];
  if (protocol === 'v2' && V2_HASH.test(id)) return [`urn:btmh:1220${id}`];
  if (protocol !== 'hybrid') return undefined;
  const [v1, v2, extra] = id.split('-');
  if (extra !== undefined || !V1_HASH.test(v1) || !V2_HASH.test(v2)) return undefined;
  return [`urn:btih:${v1}`, `urn:btmh:1220${v2}`];
}
