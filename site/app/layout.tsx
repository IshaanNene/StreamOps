import type { Metadata, Viewport } from "next";
import { JetBrains_Mono, Schibsted_Grotesk } from "next/font/google";
import type { ReactNode } from "react";
import { Footer, Header } from "@/components/chrome";
import "./globals.css";

const sans = Schibsted_Grotesk({ subsets: ["latin"], variable: "--sans" });
const mono = JetBrains_Mono({ subsets: ["latin"], variable: "--mono" });

export const viewport: Viewport = { colorScheme: "light", themeColor: "#f6f4ed" };
export const metadata: Metadata = {
  title: { default: "StreamOps: find the event that broke your pipeline", template: "%s | StreamOps" },
  description: "An open source console for Kafka. Build Flink pipelines, open a broken event, watch consumer lag, and ask questions with your own model.",
};

export default function RootLayout({ children }: { children: ReactNode }) {
  return (
    <html lang="en" className={`${sans.variable} ${mono.variable}`}>
      <body>
        <a href="#content" className="skip">Skip to content</a>
        <Header />
        <div id="content">{children}</div>
        <Footer />
      </body>
    </html>
  );
}
