import type { MetadataRoute } from "next";
import { canonicalDocsUrl } from "@/lib/seo";
import { source } from "@/lib/source";

export const revalidate = false;

export default function sitemap(): MetadataRoute.Sitemap {
  return source.getPages().map((page) => ({
    url: canonicalDocsUrl(page.url),
    lastModified: new Date(),
  }));
}
