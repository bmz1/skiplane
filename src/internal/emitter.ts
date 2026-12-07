type Listener<T> = (payload: T) => void;

/**
 * Minimal typed emitter. Unlike node's EventEmitter it never throws: listener
 * exceptions are routed to `error` listeners, and `error` without listeners is
 * dropped. Listener bugs must never change job state or kill a worker loop.
 */
export class SafeEmitter<E extends { error: { error: unknown } }> {
  private readonly listeners = new Map<keyof E, Set<Listener<never>>>();

  public on<K extends keyof E>(event: K, listener: Listener<E[K]>): void {
    let set = this.listeners.get(event);
    if (!set) {
      set = new Set();
      this.listeners.set(event, set);
    }
    set.add(listener as Listener<never>);
  }

  public off<K extends keyof E>(event: K, listener: Listener<E[K]>): void {
    this.listeners.get(event)?.delete(listener as Listener<never>);
  }

  public once<K extends keyof E>(event: K, listener: Listener<E[K]>): void {
    const wrapped: Listener<E[K]> = (payload) => {
      this.off(event, wrapped);
      listener(payload);
    };
    this.on(event, wrapped);
  }

  public emit<K extends keyof E>(event: K, payload: E[K]): void {
    const set = this.listeners.get(event);
    if (!set) {
      return;
    }
    for (const listener of [...set]) {
      try {
        (listener as Listener<E[K]>)(payload);
      } catch (error) {
        if (event !== "error") {
          this.emit("error", { error } as E["error"]);
        }
      }
    }
  }
}
