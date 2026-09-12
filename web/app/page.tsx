import { ConsoleLayout } from './components/console-layout';
import { TorrentWorkspace } from './components/torrent-workspace';

export default function Home() {
  return (
    <ConsoleLayout active="torrents" label="Torrent management">
      <TorrentWorkspace />
    </ConsoleLayout>
  );
}
