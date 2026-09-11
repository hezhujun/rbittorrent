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
          <a className="rail__item" href="#overview">Overview</a>
          <a className="rail__item" href="#torrents">Torrents</a>
          <a className="rail__item" href="#discovery">Discovery</a>
          <a className="rail__item" href="#service-settings">Settings</a>
          <div className="rail__footer"><span>Rust engine</span><code>127.0.0.1:3000</code></div>
        </nav>

        <section className="workspace">
          <nav className="mobile-section-nav" aria-label="Mobile console sections">
            <a href="#overview">Overview</a>
            <a href="#torrents">Torrents</a>
            <a href="#discovery">Discovery</a>
            <a href="#service-settings">Settings</a>
          </nav>
          <div className="workspace__intro" id="overview">
            <p className="eyebrow">Local-first BitTorrent client</p>
            <h2>One engine.<br />Two interfaces.</h2>
            <p>The existing CLI and this Web console share the same protocol core, task manager, and download state.</p>
          </div>

          <ServiceStatus />

          <TorrentWorkspace />

          <div className="facts" aria-label="Service architecture">
            <article><span>01</span><h3>Shared core</h3><p>CLI and Web requests run through the same torrent lifecycle.</p></article>
            <article><span>02</span><h3>Loopback only</h3><p>The service stays local while authentication is not configured.</p></article>
            <article><span>03</span><h3>API ready</h3><p>Inspect, add, upload, stop, restart, and remove tasks through the local API.</p></article>
          </div>
        </section>
      </div>
    </main>
  );
}
