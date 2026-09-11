'use client';

import { useState } from 'react';
import { AddTorrentForm } from './add-torrent-form';
import { DiscoveryPanel } from './discovery-panel';
import { TorrentList } from './torrent-list';

export function TorrentWorkspace() {
  const [refreshKey, setRefreshKey] = useState(0);
  const [addSubmissionPending, setAddSubmissionPending] = useState(false);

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
