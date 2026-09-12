'use client';

import { useEffect, useState } from 'react';
import { AddTorrentForm } from './add-torrent-form';
import { DiscoveryPanel } from './discovery-panel';
import { TorrentList } from './torrent-list';

export function TorrentWorkspace() {
  const [refreshKey, setRefreshKey] = useState(0);
  const [addSubmissionPending, setAddSubmissionPending] = useState(false);

  useEffect(() => {
    const refresh = () => setRefreshKey((key) => key + 1);
    window.addEventListener('rbittorrent:settings-updated', refresh);
    return () => window.removeEventListener('rbittorrent:settings-updated', refresh);
  }, []);

  return (
    <>
      <AddTorrentForm
        onAdded={() => setRefreshKey((key) => key + 1)}
        onSubmissionPendingChange={setAddSubmissionPending}
      />
      <TorrentList
        externalRefreshKey={refreshKey}
        addSubmissionPending={addSubmissionPending}
      />
      <DiscoveryPanel onAdded={() => setRefreshKey(key => key + 1)} />
    </>
  );
}
