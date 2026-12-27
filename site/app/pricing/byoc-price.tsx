"use client";

import { useState } from "react";
import { byocMonthly } from "@/content/pricing";

export function ByocPrice() {
  const [n, setN] = useState(1);
  return (
    <>
      <p className="price" aria-live="polite">${(n * byocMonthly).toLocaleString("en-US")} <small>a month, proposed</small></p>
      <div className="stepper">
        <button type="button" onClick={() => setN(n - 1)} disabled={n === 1} aria-label="Fewer data planes">−</button>
        <span>{n} data plane{n > 1 && "s"}</span>
        <button type="button" onClick={() => setN(n + 1)} disabled={n === 20} aria-label="More data planes">+</button>
      </div>
    </>
  );
}
