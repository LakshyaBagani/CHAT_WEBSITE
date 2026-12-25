/** A small observable value. Every change makes a new object, so views can compare by identity. */
export class Store<T extends object> {
  private value: T;
  private listeners = new Set<() => void>();
  constructor(value: T) { this.value = value; }
  get = (): T => this.value;
  set(change: Partial<T>): void {
    this.value = { ...this.value, ...change };
    for (const l of [...this.listeners]) l();
  }
  subscribe = (l: () => void): (() => void) => {
    this.listeners.add(l);
    return () => { this.listeners.delete(l); };
  };
}
