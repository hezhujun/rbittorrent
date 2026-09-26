// Each search owns its request and timer. Cancelling also suppresses late responses.
export function watchDiscovery<T>(
  load: (signal: AbortSignal) => Promise<T>,
  receive: (value: T) => void,
  failed: (error: unknown) => void,
  { delay = 0, repeat = false }: { delay?: number; repeat?: boolean } = {},
): () => void {
  const controller = new AbortController();
  let timer: ReturnType<typeof setTimeout>;
  const refresh = async () => {
    try {
      const value = await load(controller.signal);
      if (!controller.signal.aborted) receive(value);
    } catch (error) {
      if (!controller.signal.aborted) failed(error);
    } finally {
      if (repeat && !controller.signal.aborted) timer = setTimeout(() => void refresh(), 5000);
    }
  };
  timer = setTimeout(() => void refresh(), delay);
  return () => { controller.abort(); clearTimeout(timer); };
}
