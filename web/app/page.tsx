import { AuthGate } from './components/auth-gate';
import { ServiceStatus } from './components/service-status';
import { TorrentWorkspace } from './components/torrent-workspace';
import Link from 'next/link';
export default function Home() {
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
        <nav className="rail" aria-label="Console sections">
          <p className="rail__label">Workspace</p>
          <a className="rail__item" href="#torrents">Torrents</a>
          <a className="rail__item" href="#discovery">Discovery</a>
          <a className="rail__item" href="#service-settings">Settings</a>
          <div className="rail__footer"><span>Rust engine</span><code>127.0.0.1:3000</code></div>
        </nav>
        <section className="workspace" aria-label="Torrent management">
          <AuthGate>
            <nav className="mobile-section-nav" aria-label="Mobile console sections">
              <a href="#torrents">Torrents</a>
              <a href="#discovery">Discovery</a>
              <a href="#service-settings">Settings</a>
            </nav>
            <TorrentWorkspace />
            <ServiceStatus />
          </AuthGate>
        </section>
      </div>
    </main>
  );
}
