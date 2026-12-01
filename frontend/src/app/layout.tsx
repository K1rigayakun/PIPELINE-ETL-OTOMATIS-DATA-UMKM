import type { Metadata } from "next";
import { Open_Sans, Poppins } from "next/font/google";
import "./globals.css";

const poppins = Poppins({
  subsets: ["latin"],
  weight: ["500", "600", "700"],
  variable: "--font-poppins",
  display: "swap",
});

const openSans = Open_Sans({
  subsets: ["latin"],
  weight: ["400", "500", "600", "700"],
  variable: "--font-open-sans",
  display: "swap",
});

export const metadata: Metadata = {
  title: "UMKM DataPulse — Monitoring & Audit Kualitas Data Real-Time",
  description:
    "Sistem Basis Data Hibrida PostgreSQL 16 & MongoDB 7 dengan Pipeline ETL Otomatis untuk Katalog UMKM KKI Bank Indonesia dan Portal Satu Data Indonesia.",
};

export default function RootLayout({
  children,
}: Readonly<{
  children: React.ReactNode;
}>) {
  return (
    <html lang="id" className={`${poppins.variable} ${openSans.variable}`}>
      <body className="saas-analytics antialiased selection:bg-[#A0E0EF]/60 selection:text-[#1B365D]">
        {children}
      </body>
    </html>
  );
}
