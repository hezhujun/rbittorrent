import type { Metadata } from 'next';
import './globals.css';
import { LanguageProvider } from './components/language-provider';

const siteUrl = process.env.NEXT_PUBLIC_SITE_URL ?? 'http://127.0.0.1:5173';

export const metadata: Metadata = {
  metadataBase: new URL(siteUrl),
  title: 'rbittorrent · Web console',
  description: 'A local Web console for the rbittorrent learning client.',
  openGraph: {
    title: 'rbittorrent',
    description: 'Local-first BitTorrent web console',
    images: [{ url: '/og.png', width: 1200, height: 630 }],
  },
  twitter: {
    card: 'summary_large_image',
    title: 'rbittorrent',
    description: 'Local-first BitTorrent web console',
    images: ['/og.png'],
  },
};

export default function RootLayout({ children }: Readonly<{ children: React.ReactNode }>) {
  return <html lang="en"><body><LanguageProvider>{children}</LanguageProvider></body></html>;
}
