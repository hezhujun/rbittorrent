import { readFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { describe, expect, it } from 'vitest';
import { isTorrentDetail, isTorrentSummary, torrentStatuses } from './torrents';
import { isTorrentPeer } from './peers';
import { isHealthResponse, isServiceSettings, isTrafficTotals } from './service';
import { isStartupStatus } from './startup';
import { isAuthStatus, isSessionResponse } from './auth';
import { isCollectorOptions, parseDiscoveryDetail, parseDiscoverySnapshot } from './discovery';

type Json = null | boolean | number | string | Json[] | { [key: string]: Json };
type Case = { family: string; name: string; response: Json };
const path = process.env.RBITTORRENT_API_CONTRACT_INPUT
  ?? resolve(import.meta.dirname, '../../../../tests/resources/api-contracts-v1.json');
const fixture = JSON.parse(readFileSync(path, 'utf8')) as { schemaVersion: number; producer: string; cases: Case[] };
const record = (value: Json) => value as { [key: string]: Json };
const family = (name: string) => fixture.cases.filter(item => item.family === name);
function accepts(kind: string, value: Json): boolean {
  try {
    switch (kind) {
      case 'torrentSummary': return isTorrentSummary(value);
      case 'torrentDetail': return isTorrentDetail(value);
      case 'peer': return isTorrentPeer(value);
      case 'settings': return isServiceSettings(value, true);
      case 'traffic': return isTrafficTotals(value);
      case 'health': return isHealthResponse(value);
      case 'startup': return isStartupStatus(value);
      case 'authStatus': return isAuthStatus(value);
      case 'session': return isSessionResponse(value);
      case 'collectorOptions': return isCollectorOptions(value);
      case 'discoverySnapshot': {
        const response = record(value);
        parseDiscoverySnapshot(response.page, response.status);
        return true;
      }
      case 'discoveryDetail': {
        const response = record(value);
        parseDiscoveryDetail(response, record(response.torrent).id as string);
        return true;
      }
      default: throw new Error(`Unregistered contract family: ${kind}`);
    }
  } catch { return false; }
}
function fields(value: Json, prefix: string[] = []): string[][] {
  if (value === null || typeof value !== 'object') return [prefix];
  if (Array.isArray(value)) return value.flatMap((item, index) => fields(item, [...prefix, String(index)]));
  return Object.entries(value).flatMap(([key, item]) => [[...prefix, key],
    ...(item !== null && typeof item === 'object' ? fields(item, [...prefix, key]) : [])]);
}
function mutate(value: Json, path: string[], replacement: Json | undefined): Json {
  const clone = structuredClone(value);
  let parent = record(clone);
  for (const key of path.slice(0, -1)) parent = record(parent[key]);
  if (replacement === undefined) delete parent[path.at(-1)!];
  else parent[path.at(-1)!] = replacement;
  // HTTP JSON cannot contain sparse array holes; deletion becomes null on the wire.
  return JSON.parse(JSON.stringify(clone)) as Json;
}
function optional(kind: string, path: string[]): boolean {
  if (kind === 'torrentDetail' && path.length === 3 && path[0] === 'files' && path[2] === 'completedBytes') return true;
  if (['torrentSummary', 'torrentDetail'].includes(kind) && path.length === 1
    && ['stopReason', 'error', 'retryAttempt', 'nextRetryAt'].includes(path[0])) return true;
  const peer = kind === 'peer' ? path.length === 1 : path.length === 3 && path[0] === 'peers';
  if (peer && !['address', 'peerId'].includes(path.at(-1)!)) return true;
  return kind === 'torrentDetail' && path.length === 3 && path[0] === 'trackers'
    && !['url', 'status'].includes(path[2]);
}
function nullable(kind: string, path: string[]): boolean {
  const key = path.at(-1)!;
  if (kind === 'startup') return path.length === 1 && key === 'currentTaskId';
  if (kind === 'peer' || (kind === 'torrentDetail' && path[0] === 'peers'))
    return ['client', 'transport', 'availablePieces', 'totalPieces'].includes(key);
  if (kind === 'torrentDetail') return path.join('.') === 'downloadPath'
    || (path[0] === 'trackers' && !['url', 'status', 'source'].includes(key));
  if (kind === 'collectorOptions') return ['metadataStorageBytes', 'failedRetentionDays'].includes(key);
  if (kind === 'discoverySnapshot' || kind === 'discoveryDetail')
    return ['name', 'error', 'v1Hash', 'v2Hash', 'totalBytes', 'lastRoutingResponseAt', 'endpoint'].includes(key);
  return false;
}
function values(items: Case[], key: string): Set<Json> {
  return new Set(items.map(item => record(item.response)[key]));
}

describe('actual Rust HTTP serialization → existing TypeScript runtime contracts', () => {
  it('has a versioned, nonempty matrix with unique case names and every response family', () => {
    expect(fixture.schemaVersion).toBe(1);
    expect(fixture.producer).toBe('rbittorrent-service actual response serialization');
    expect(new Set(fixture.cases.map(item => `${item.family}/${item.name}`)).size).toBe(fixture.cases.length);
    expect(new Set(fixture.cases.map(item => item.family))).toEqual(new Set([
      'torrentSummary', 'torrentDetail', 'peer', 'settings', 'traffic', 'health',
      'authStatus', 'session', 'collectorOptions', 'discoverySnapshot', 'discoveryDetail', 'startup',
    ]));
  });
  for (const item of fixture.cases) {
    it(`${item.family}/${item.name}: accepts backend serialization and rejects structural drift`, () => {
      expect(accepts(item.family, item.response)).toBe(true);
      for (const path of fields(item.response)) {
        const at = path.join('.');
        // An object cannot stand in for any serialized scalar/array in these DTOs.
        // Nested object containers are checked via their own mandatory fields.
        expect(accepts(item.family, mutate(item.response, path, {})), `${at}: wrong type`).toBe(false);
        if (!optional(item.family, path))
          expect(accepts(item.family, mutate(item.response, path, undefined)), `${at}: missing`).toBe(false);
        if (!nullable(item.family, path))
          expect(accepts(item.family, mutate(item.response, path, null)), `${at}: null`).toBe(false);
      }
    });
  }
  it('covers startup phases with explicit nullable current task and queue ids', () => {
    expect(values(family('startup'), 'phase')).toEqual(new Set(['recovering', 'ready', 'stopping']));
    expect(family('startup').some(item => record(item.response).currentTaskId === null)).toBe(true);
    expect(family('startup').some(item => typeof record(item.response).currentTaskId === 'string')).toBe(true);
  });
  it('covers task states, retry/stop presence, protocols, sources, and null/filled details', () => {
    for (const kind of ['torrentSummary', 'torrentDetail']) {
      expect(values(family(kind), 'status')).toEqual(new Set(torrentStatuses));
      expect(family(kind)).toHaveLength(14);
      const retry = family(kind).find(item => record(item.response).status === 'waiting_for_retry')!;
      expect(record(retry.response)).toHaveProperty('retryAttempt');
      expect(record(retry.response)).toHaveProperty('nextRetryAt');
      const running = family(kind).find(item => record(item.response).status === 'running')!;
      for (const key of ['error', 'retryAttempt', 'nextRetryAt', 'stopReason']) expect(record(running.response)).not.toHaveProperty(key);
      expect(values(family(kind).filter(item => record(item.response).status === 'stopped'), 'stopReason'))
        .toEqual(new Set(['user_stopped', 'service_shutdown']));
    }
    expect(values(family('torrentDetail'), 'protocol')).toEqual(new Set(['v1', 'v2', 'hybrid', 'unknown']));
    expect(values(family('torrentDetail'), 'sourceType')).toEqual(new Set(['magnet', 'http', 'torrent_file', 'unknown']));
    expect(values(family('torrentDetail'), 'downloadPath')).toEqual(new Set([null, '/downloads/fixture']));
    expect(values(family('peer'), 'transport')).toEqual(new Set([null, 'tcp', 'mse-tcp', 'utp', 'webtorrent']));
    expect(values(family('peer'), 'direction')).toEqual(new Set(['inbound', 'outbound']));
    const details = family('torrentDetail').map(item => record(item.response));
    const trackers = details.flatMap(item => item.trackers as Json[]).map(record);
    expect(new Set(trackers.map(item => item.status))).toEqual(new Set(['not_contacted', 'updating', 'working', 'empty', 'cooling_down', 'rejected', 'failed', 'enabled', 'disabled']));
    expect(new Set(trackers.map(item => item.source))).toEqual(new Set(['torrent', 'public', 'tex', 'local', 'dht', 'pex', 'lsd']));
    const diagnostics = details.flatMap(item => item.peerDiagnostics as Json[]).map(record);
    expect(new Set(diagnostics.map(item => item.source))).toEqual(new Set(['manual', 'network']));
    expect(new Set(diagnostics.map(item => item.status))).toEqual(new Set(['queued', 'connecting', 'connected', 'failed', 'rejected']));
  });
  it('covers all discovery dimensions, bootstrap outcomes/stages and nullable limits', () => {
    const items = family('discoveryDetail').map(item => ({ ...item, response: record(item.response).torrent }));
    expect(items).toHaveLength(48);
    expect(values(items, 'version')).toEqual(new Set(['unknown', 'v1', 'v2', 'hybrid']));
    expect(values(items, 'status')).toEqual(new Set(['pending', 'fetching', 'ready', 'retry_wait']));
    expect(values(items, 'source')).toEqual(new Set(['get_peers', 'announce_peer', 'lsd']));
    const bootstrap = family('discoverySnapshot').map(item => record(record(record(item.response).status).bootstrap));
    expect(new Set(bootstrap.map(item => item.outcome))).toEqual(new Set(['not_started', 'running', 'succeeded', 'failed', 'timed_out']));
    expect(new Set(bootstrap.flatMap(item => (item.steps as Json[]).map(step => record(step).stage))))
      .toEqual(new Set(['dns', 'entry_query', 'lookup']));
    expect(values(family('collectorOptions'), 'metadataStorageBytes')).toEqual(new Set([null, Number.MAX_SAFE_INTEGER]));
  });
  it('rejects new enum spellings, invalid ranges and inconsistent cross-field invariants', () => {
    const sample = (kind: string) => family(kind).find(item => fields(item.response).length > 20)?.response ?? family(kind)[0].response;
    for (const [kind, path] of [
      ['torrentSummary', ['status']], ['torrentDetail', ['protocol']], ['torrentDetail', ['sourceType']],
      ['startup', ['phase']], ['peer', ['direction']], ['peer', ['transport']], ['health', ['status']],
      ['discoveryDetail', ['torrent', 'version']], ['discoveryDetail', ['torrent', 'status']],
      ['discoveryDetail', ['torrent', 'source']], ['discoverySnapshot', ['status', 'bootstrap', 'outcome']],
    ] as [string, string[]][]) expect(accepts(kind, mutate(sample(kind), path, 'future_enum'))).toBe(false);
    for (const [kind, key] of [['startup', 'total'], ['torrentSummary', 'totalBytes'], ['peer', 'sessionId'], ['traffic', 'uploadedBytes'], ['settings', 'maxWorkingTrackers'], ['session', 'expiresInSeconds'], ['collectorOptions', 'maxMetadataBytes']])
      expect(accepts(kind, mutate(sample(kind), [key], -1))).toBe(false);
    expect(accepts('torrentSummary', mutate(sample('torrentSummary'), ['verifiedPieces'], 999))).toBe(false);
    const inventory = family('peer').find(item => record(item.response).totalPieces !== null)!.response;
    expect(accepts('peer', mutate(inventory, ['availablePieces'], 999))).toBe(false);
    expect(accepts('peer', mutate(inventory, ['totalPieces'], null))).toBe(false);
    expect(accepts('session', mutate(sample('session'), ['token'], ''))).toBe(false);
  });
});
