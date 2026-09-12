import Link from 'next/link';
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
        <Link className="brand" href="/" aria-label="rbittorrent home">
          <span className="brand__mark">RB</span>
          <span><strong>rbittorrent</strong><small>web console</small></span>
        </Link>
        <div className="topbar__protocol"><span>Local API</span><code>v1</code></div>
      </header>
      <div className="console-grid">
        <nav className="rail" aria-label="Console pages">
          <p className="rail__label">Workspace</p>
          {sections.map((section) => (
            <Link
              key={section.id}
              className="rail__item"
              href={section.href}
              aria-current={active === section.id ? 'page' : undefined}
            >
              {section.label}
            </Link>
          ))}
          <div className="rail__footer"><span>Rust engine</span><code>127.0.0.1:3000</code></div>
        </nav>
        <section className="workspace" aria-label={label}>
          <AuthGate>
            <nav className="mobile-section-nav" aria-label="Mobile console pages">
              {sections.map((section) => (
                <Link
                  key={section.id}
                  href={section.href}
                  aria-current={active === section.id ? 'page' : undefined}
                >
                  {section.label}
                </Link>
              ))}
            </nav>
            {children}
          </AuthGate>
        </section>
      </div>
    </main>
  );
}
