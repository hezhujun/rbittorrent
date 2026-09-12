import { ConsoleLayout } from '../components/console-layout';
import { ServiceStatus } from '../components/service-status';

export default function SettingsPage() {
  return (
    <ConsoleLayout active="settings" label="Service settings">
      <ServiceStatus />
    </ConsoleLayout>
  );
}
