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
  const profile = await loadProfile("supplier", cnpj);
  if (profile === null) {
    return { title: "Página não encontrada | Lumescope", robots: { index: false } };
  }
  return {
    title: titleOf("supplier", profile),
    description: descriptionOf("supplier", profile),
    alternates: { canonical: `${profile.siteUrl}/fornecedor/${profile.cnpj}` },
  };
}

export default async function Page({ params }: Props) {
  const { cnpj } = await params;
  const profile = await loadProfile("supplier", cnpj);
  if (profile === null) {
    notFound();
  }
  return <ProfileView role="supplier" profile={profile} />;
}
