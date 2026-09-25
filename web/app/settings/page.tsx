import { LanguageSettings } from '../components/language-settings';
import { DhtSettings } from '../components/dht-settings';
import { ConsoleLayout } from '../components/console-layout';
import { ServiceStatus } from '../components/service-status';
import { PasswordSettings } from '../components/password-settings';

export default function SettingsPage() {
  return (
    <ConsoleLayout active="settings" label="Service settings">
      <LanguageSettings />
      <ServiceStatus />
      <DhtSettings />
      <PasswordSettings />
    </ConsoleLayout>
  );
}
