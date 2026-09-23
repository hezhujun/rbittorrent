export type AccessState = 'checking' | 'open' | 'locked' | 'unavailable';
export type AccessEvent = { type: 'available'; enabled: boolean; hasToken: boolean } | { type: 'unavailable' } | { type: 'retry' } | { type: 'unauthorized' };
export function accessState(state: AccessState, event: AccessEvent): AccessState {
  switch (event.type) {
    case 'available': return !event.enabled || event.hasToken ? 'open' : 'locked';
    case 'unavailable': return state === 'open' ? 'open' : 'unavailable';
    case 'retry': return state === 'open' ? 'open' : 'checking';
    case 'unauthorized': return 'locked';
  }
}
