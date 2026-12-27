import type { NextConfig } from "next";

const config: NextConfig = {
  output: "standalone",
  poweredByHeader: false,
  // Compression would hold back server-sent events. Everything is local anyway.
  compress: false,
  async headers() {
    return [
      {
        source: "/:path*",
        headers: [
          // The console can change infrastructure, so no other page may frame it.
          { key: "Content-Security-Policy", value: "frame-ancestors 'none'" },
          { key: "X-Content-Type-Options", value: "nosniff" },
          { key: "Referrer-Policy", value: "same-origin" },
        ],
      },
    ];
  },
};

export default config;
