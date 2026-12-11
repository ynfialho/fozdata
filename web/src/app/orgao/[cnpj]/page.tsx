import type { Metadata } from "next";
import { notFound } from "next/navigation";

import { ProfileView } from "@/components/profile-view";
import { descriptionOf, loadProfile, titleOf } from "@/lib/profile";

export const revalidate = 86_400;
export const dynamicParams = true;

interface Props {
  params: Promise<{ cnpj: string }>;
}

export function generateStaticParams(): { cnpj: string }[] {
  return [];
}

export async function generateMetadata({ params }: Props): Promise<Metadata> {
  const { cnpj } = await params;
  const profile = await loadProfile("buyer", cnpj);
  if (profile === null) {
    return { title: "Página não encontrada | Lumescope", robots: { index: false } };
  }
  return {
    title: titleOf("buyer", profile),
    description: descriptionOf("buyer", profile),
    alternates: { canonical: `${profile.siteUrl}/orgao/${profile.cnpj}` },
  };
}

export default async function Page({ params }: Props) {
  const { cnpj } = await params;
  const profile = await loadProfile("buyer", cnpj);
  if (profile === null) {
    notFound();
  }
  return <ProfileView role="buyer" profile={profile} />;
}
