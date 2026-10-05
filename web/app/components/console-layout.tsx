'use client';
import { useI18n } from './language-provider';
/* eslint-disable @next/next/no-html-link-for-pages -- Use document navigation for the production console; client routing can leave the previous page visible. */
import { LanguageSelector } from './language-settings';
import { BackendProvider } from './backend-provider';
import { StartupProvider } from './startup-provider';
import { AuthGate } from './auth-gate';
import { webBuildVersion } from '../lib/version';

type ConsoleSection = 'torrents' | 'discovery' | 'settings';

type ConsoleLayoutProps = {
  active: ConsoleSection;
  children: React.ReactNode;
  label: string;
};

const sections = [
  { id: 'torrents', href: '/', label: 'Torrents' },
  { id: 'discovery', href: '/discovery', label: 'Discovery' },
  { id: 'settings', href: '/settings', label: 'Settings' },
] satisfies { id: ConsoleSection; href: string; label: string }[];

export function ConsoleLayout({ active, children, label }: ConsoleLayoutProps) {
  const { t } = useI18n();
  return (
    <main className="console-shell">
      <header className="topbar">
        <a className="brand" href="/" aria-label={t("rbittorrent home")}>
          <span className="brand__mark">{t("RB")}</span>
          <span><strong>{t("rbittorrent")}</strong><small>{t("web console")}</small></span>
        </a>
        <LanguageSelector compact />
        <div className="topbar__protocol"><span>{t("Service API")}</span><code>{t("v1")}</code></div>
      </header>
      <div className="console-grid">
        <nav className="rail" aria-label={t("Console pages")}>
          <p className="rail__label">{t("Workspace")}</p>
          {sections.map((section) => (
            <a
              key={section.id}
              className="rail__item"
              href={section.href}
              aria-current={active === section.id ? 'page' : undefined}
            >
              {t(section.label)}
            </a>
          ))}
          <div className="rail__footer"><span>Web</span><a href="/version.json"><code>v{webBuildVersion.version}</code></a></div>
        </nav>
        <section className="workspace" aria-label={t(label)}>
          <BackendProvider><AuthGate><StartupProvider>
            <nav className="mobile-section-nav" aria-label={t("Mobile console pages")}>
              {sections.map((section) => (
                <a
                  key={section.id}
                  href={section.href}
                  aria-current={active === section.id ? 'page' : undefined}
                >
                  {t(section.label)}
                </a>
              ))}
            </nav>
            {children}
          </StartupProvider></AuthGate></BackendProvider>
        </section>
      </div>
    </main>
  );
}
