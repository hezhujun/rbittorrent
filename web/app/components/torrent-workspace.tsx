'use client';

import { useState } from 'react';
import { AddTorrentForm } from './add-torrent-form';
import { TorrentList } from './torrent-list';

export function TorrentWorkspace() {
  const [refreshKey, setRefreshKey] = useState(0);

  return (
    <>
      <AddTorrentForm
        onAdded={() => setRefreshKey((key) => key + 1)}
      />
      <TorrentList externalRefreshKey={refreshKey} />
    </>
  );
}
