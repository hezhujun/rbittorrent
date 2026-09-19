import { DhtSettings } from '../components/dht-settings';
import { ConsoleLayout } from '../components/console-layout';
import { DiscoveryPanel } from '../components/discovery-panel';

export default function DiscoveryPage() {
  return (
    <ConsoleLayout active="discovery" label="Torrent discovery">
      <DhtSettings />
      <DiscoveryPanel />
    </ConsoleLayout>
  );
}
