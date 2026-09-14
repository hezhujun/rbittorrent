export function pollTorrentDetail<T>(
  fetch: () => Promise<T>,
  receive: (value: T) => void,
  failed: (error: unknown) => void,
): () => void {
  let stopped = false;
  let timer: ReturnType<typeof setTimeout>;
  const refresh = async () => {
    try {
      const value = await fetch();
      if (!stopped) receive(value);
    } catch (error) {
      if (!stopped) failed(error);
    } finally {
      if (!stopped) timer = setTimeout(() => void refresh(), 1000);
    }
  };
  timer = setTimeout(() => void refresh(), 1000);
  return () => { stopped = true; clearTimeout(timer); };
}
