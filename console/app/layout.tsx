import type { Viewport } from "next";
import type { ReactNode } from "react";
import { Shell } from "@/components/shell";
import { Providers } from "@/lib/live";
import "./globals.css";

// Pages set their own title in PageHead, because most depend on loaded data.
export const viewport: Viewport = { colorScheme: "light dark" };

export default function RootLayout({ children }: { children: ReactNode }) {
  return (
    <html lang="en">
      <body>
        <Providers>
          <Shell>{children}</Shell>
        </Providers>
      </body>
    </html>
  );
}
