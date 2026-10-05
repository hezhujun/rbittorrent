export type BuildVersion = Readonly<{
  version: string;
  commit: string | null;
  dirty: boolean | null;
}>;

// Vite replaces this define during compilation for both server and browser.
// Runtime environment variables and backend selection cannot alter this identity.
export const webBuildVersion: BuildVersion = Object.freeze(__RBITTORRENT_WEB_BUILD__);
