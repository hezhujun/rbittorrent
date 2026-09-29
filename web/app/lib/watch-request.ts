/** One effect owns its timer and request. Cancellation also ignores transports
 * that resolve after abort. The next delay starts after the current request. */
export function watchRequest<T>(
  load: (signal: AbortSignal) => Promise<T>,
  receive: (value: T) => void,
  failed: (error: unknown) => void,
  {
    initialDelay,
    successDelay = null,
    failureDelay = null,
  }: {
    initialDelay?: number;
    successDelay?: number | null | ((value: T) => number | null);
    failureDelay?: number | null;
  } = {},
): () => void {
  const controller = new AbortController();
  let timer: ReturnType<typeof setTimeout> | undefined;
  const refresh = async () => {
    let delay: number | null = null;
    try {
      const value = await load(controller.signal);
      if (controller.signal.aborted) return;
      receive(value);
      delay = typeof successDelay === 'function' ? successDelay(value) : successDelay;
    } catch (error) {
      if (controller.signal.aborted) return;
      failed(error);
      delay = failureDelay;
    }
    if (!controller.signal.aborted && delay !== null) {
      timer = setTimeout(() => void refresh(), delay);
    }
  };
  if (initialDelay === undefined) void refresh();
  else timer = setTimeout(() => void refresh(), initialDelay);
  return () => {
    controller.abort();
    if (timer !== undefined) clearTimeout(timer);
  };
}
