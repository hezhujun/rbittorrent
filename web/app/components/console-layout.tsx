/* eslint-disable @next/next/no-html-link-for-pages -- Use document navigation for the production console; client routing can leave the previous page visible. */
import { BackendProvider } from './backend-provider';
import { AuthGate } from './auth-gate';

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
  return (
    <main className="console-shell">
      <header className="topbar">
        <a className="brand" href="/" aria-label="rbittorrent home">
          <span className="brand__mark">RB</span>
          <span><strong>rbittorrent</strong><small>web console</small></span>
        </a>
        <div className="topbar__protocol"><span>Service API</span><code>v1</code></div>
      </header>
      <div className="console-grid">
        <nav className="rail" aria-label="Console pages">
          <p className="rail__label">Workspace</p>
          {sections.map((section) => (
            <a
              key={section.id}
              className="rail__item"
              href={section.href}
              aria-current={active === section.id ? 'page' : undefined}
            >
              {section.label}
            </a>
          ))}
          <div className="rail__footer"><span>Rust engine</span><code>Remote ready</code></div>
        </nav>
        <section className="workspace" aria-label={label}>
          <BackendProvider><AuthGate>
            <nav className="mobile-section-nav" aria-label="Mobile console pages">
              {sections.map((section) => (
                <a
                  key={section.id}
                  href={section.href}
                  aria-current={active === section.id ? 'page' : undefined}
                >
                  {section.label}
                </a>
              ))}
            </nav>
            {children}
          </AuthGate></BackendProvider>
        </section>
      </div>
    </main>
  );
}
