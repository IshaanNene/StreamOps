const whole = new Intl.NumberFormat("en-US", { maximumFractionDigits: 0 });
const compact = new Intl.NumberFormat("en-US", { notation: "compact", maximumFractionDigits: 1 });

export const count = (n: number) => whole.format(n);
export const short = (n: number) => (Math.abs(n) < 10_000 ? whole.format(n) : compact.format(n));

/** Never shows a slow trickle as zero, which would mean that nothing arrives. */
export function rate(n: number): string {
  if (n > 0 && n < 0.05) return "<0.1";
  return n > 0 && n < 9.95 ? n.toFixed(1) : whole.format(n);
}

const pad = (n: number, width = 2) => String(n).padStart(width, "0");

export function clock(iso: string, millis = false): string {
  const d = new Date(iso);
  const time = `${pad(d.getHours())}:${pad(d.getMinutes())}:${pad(d.getSeconds())}`;
  return millis ? `${time}.${pad(d.getMilliseconds(), 3)}` : time;
}

export function dateTime(iso: string, millis = false): string {
  const d = new Date(iso);
  return `${d.getFullYear()}-${pad(d.getMonth() + 1)}-${pad(d.getDate())} ${clock(iso, millis)}`;
}

/** Leaves out the date for today, when it would only be noise. */
export function when(iso: string, millis = false): string {
  return new Date(iso).toDateString() === new Date().toDateString() ? clock(iso, millis) : dateTime(iso, millis);
}

export function duration(seconds: number): string {
  if (seconds < 1) return "under 1 s";
  if (seconds < 90) return `${Math.round(seconds)} s`;
  const minutes = Math.round(seconds / 60);
  if (minutes < 90) return `${minutes} min`;
  return `${(seconds / 3600).toFixed(1)} h`;
}

export function bytes(n: number): string {
  if (n < 1024) return `${n} B`;
  const kilobytes = (n / 1024).toFixed(1);
  if (kilobytes !== "1024.0" && n < 1024 * 1024) return `${kilobytes} KB`;
  return `${(n / 1024 / 1024).toFixed(1)} MB`;
}
