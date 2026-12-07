/** A latch the poll loop sleeps on; `notify()` before `wait()` is not lost. */
export class Wakeup {
  private pending = false;
  private resolve?: () => void;

  public notify(): void {
    if (this.resolve) {
      this.resolve();
    } else {
      this.pending = true;
    }
  }

  public wait(ms: number, signal: AbortSignal): Promise<void> {
    if (this.pending || signal.aborted) {
      this.pending = false;
      return Promise.resolve();
    }
    return new Promise<void>((resolve) => {
      const done = () => {
        clearTimeout(timer);
        signal.removeEventListener("abort", done);
        this.resolve = undefined;
        resolve();
      };
      const timer = setTimeout(done, ms);
      signal.addEventListener("abort", done, { once: true });
      this.resolve = done;
    });
  }
}
