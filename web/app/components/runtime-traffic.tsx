'use client';

import { useEffect, useState } from 'react';
import { fetchTraffic, type TrafficTotals } from '../lib/traffic';
import { formatBytes } from '../lib/torrents';

export function RuntimeTraffic() {
  const [totals, setTotals] = useState<TrafficTotals>();
  const [offline, setOffline] = useState(false);
  useEffect(() => {
    const controller = new AbortController();
    let timer: ReturnType<typeof setTimeout> | undefined;
    const load = async () => {
      try {
        const value = await fetchTraffic(controller.signal);
        if (controller.signal.aborted) return;
        setTotals(value);
        setOffline(false);
      } catch {
        if (controller.signal.aborted) return;
        setOffline(true);
      }
      timer = setTimeout(() => void load(), 1_000);
    };
    void load();
    return () => { controller.abort(); if (timer !== undefined) clearTimeout(timer); };
  }, []);
  return (
    <section className="runtime-traffic" aria-label="本次服务运行流量">
      <div className="runtime-traffic__heading">
        <h2>本次服务运行</h2>
        <p>所有任务累计 · 包含已移除任务 · 服务重启后清零</p>
      </div>
      <dl className="runtime-traffic__totals">
        <div>
          <dt>总下载量</dt>
          <dd>{totals ? formatBytes(totals.downloadedBytes) : '—'}</dd>
        </div>
        <div>
          <dt>总上传量</dt>
          <dd>{totals ? formatBytes(totals.uploadedBytes) : '—'}</dd>
        </div>
      </dl>
      <p className="runtime-traffic__status" role="status">
        {offline
          ? (totals ? '连接中断，显示上次统计' : '暂时无法获取流量统计')
          : (totals ? '每秒刷新 · 仅统计文件数据，不含协议开销' : '正在获取流量统计…')}
      </p>
    </section>
  );
}
