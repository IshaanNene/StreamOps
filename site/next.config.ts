import type { NextConfig } from "next";

// Plain files in out/, so any static host can serve the site.
export default { output: "export", trailingSlash: true, images: { unoptimized: true } } satisfies NextConfig;
