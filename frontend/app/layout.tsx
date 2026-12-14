import type { Metadata } from "next";
import "./globals.css";

export const metadata: Metadata = {
  title: "ChronoGraph | Temporal GraphRAG for Enterprise Forensics",
  description:
    "AI-powered Temporal GraphRAG intelligence platform for engineering history, decisions, and root-cause forensics.",
};

export default function RootLayout({
  children,
}: Readonly<{ children: React.ReactNode }>) {
  return (
    <html lang="en" className="dark">
      <body className="bg-navy-950 text-slate-100 antialiased">{children}</body>
    </html>
  );
}
