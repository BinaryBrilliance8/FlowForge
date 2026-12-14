import type { Metadata } from "next";
import "./style.css";

export const metadata: Metadata = {
  title: "FlowForge • Workflows",
  description: "Design workflows, follow runs and recover failed steps.",
};

export default function Layout({
  children,
}: Readonly<{ children: React.ReactNode }>) {
  return (
    <html lang="en">
      <body>{children}</body>
    </html>
  );
}
