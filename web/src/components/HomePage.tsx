"use client";

import { JSX } from "react";
import { MeshOsSection } from "@/components/MeshOsSection";
// import { SeedBanner } from "@/components/SeedBanner";
import { HeroSection } from "@/components/HeroSection";
import { MikoshiSection } from "@/components/MikoshiSection";
import { DatafortsSection } from "@/components/DatafortsSection";
import { ComponentsSection } from "@/components/ComponentsSection";
import { InstallSection } from "@/components/InstallSection";
import { ApplicationsSection } from "@/components/ApplicationsSection";
import { ReleasesSection } from "@/components/ReleasesSection";
import { ClosingSection } from "@/components/ClosingSection";
import { Footer } from "@/components/Footer";
import { NavBar } from "@/components/NavBar";
import { BlackwallSection } from "@/components/BlackwallSection";
import { ComputeRuntimeSection } from "@/components/ComputeRuntimeSection";
import { BenchmarksSection } from "@/components/BenchmarksSection";
import { PropertiesSection } from "@/components/PropertiesSection";
import { WhyNotBestEffortSection } from "@/components/WhyNotBestEffortSection";
import { TopologyClassesSection } from "@/components/TopologyClassesSection";
import { PageContainer } from "@/components/PageContainer";
import type { HomeRelease } from "@/lib/repo-info";

// The landing page's body. A client component because several sections
// below rely on it (state and hooks without their own "use client").
export function HomePage({
  releases,
  totalReleases,
}: {
  releases: ReadonlyArray<HomeRelease>;
  totalReleases: number;
}): JSX.Element {
  return (
    <PageContainer className="world-field world-notebook field-grain">
      <NavBar world="field" />
      <main className="pt-[84px] max-w-[1440px] mx-auto">
        {/*<SeedBanner />*/}
        <HeroSection />
        <WhyNotBestEffortSection />
        <TopologyClassesSection />
        <PropertiesSection />
        <BenchmarksSection />
        <MikoshiSection />
        <ComputeRuntimeSection />
        <DatafortsSection />
        <MeshOsSection />
        <ComponentsSection />
        <InstallSection />
        <ApplicationsSection />
        <BlackwallSection />
        <ReleasesSection releases={releases} total={totalReleases} />
        <ClosingSection />
        <Footer world="field" />
      </main>
    </PageContainer>
  );
}
