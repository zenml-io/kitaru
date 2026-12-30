import { readFile } from "node:fs/promises";
import { join } from "node:path";
import { ImageResponse } from "@takumi-rs/image-response";
import { notFound } from "next/navigation";
import { getPageImage, source } from "@/lib/source";
import {
  KITARU_MARK_PATH,
  KITARU_WORDMARK_HEIGHT,
  KITARU_WORDMARK_PATHS,
  KITARU_WORDMARK_VIEWBOX,
  KITARU_WORDMARK_WIDTH,
} from "@/lib/wordmark";

// Colors follow the brand Figma "Template - Release / Kitaru" social card.
const orange600 = "#b65915";
const orange50 = "#fcf7f3";
const cream = "#f6f9f1";
const sand100 = "#eee8dc";

function KitaruWordmark({ height }: { height: number }) {
  return (
    <svg
      xmlns="http://www.w3.org/2000/svg"
      width={Math.round(
        (height * KITARU_WORDMARK_WIDTH) / KITARU_WORDMARK_HEIGHT,
      )}
      height={height}
      viewBox={KITARU_WORDMARK_VIEWBOX}
      fill="none"
    >
      <title>Kitaru</title>
      {KITARU_WORDMARK_PATHS.map((d) => (
        <path key={d.slice(0, 24)} d={d} fill="currentColor" />
      ))}
    </svg>
  );
}

function KitaruOgImage({
  title,
  description,
}: {
  title: string;
  description?: string;
}) {
  return (
    <div
      style={{
        display: "flex",
        position: "relative",
        width: "100%",
        height: "100%",
        overflow: "hidden",
        backgroundColor: orange600,
        color: cream,
      }}
    >
      {/* Ghost mark, bleeding off the bottom-right corner like the social template. */}
      <svg
        xmlns="http://www.w3.org/2000/svg"
        width="600"
        height="577"
        viewBox="0 0 259.41 249.425"
        fill="none"
        style={{
          position: "absolute",
          right: "-170px",
          bottom: "-190px",
          color: "rgba(252, 247, 243, 0.09)",
        }}
      >
        <title>Kitaru mark</title>
        <path d={KITARU_MARK_PATH} fill="currentColor" />
      </svg>

      <div
        style={{
          display: "flex",
          flexDirection: "column",
          width: "100%",
          height: "100%",
          padding: "64px 72px",
        }}
      >
        <div
          style={{
            display: "flex",
            alignSelf: "flex-start",
            padding: "10px 22px",
            borderRadius: "100px",
            backgroundColor: "rgba(251, 232, 218, 0.2)",
            color: orange50,
            fontFamily: "JetBrains Mono",
            fontSize: "18px",
            fontWeight: 500,
            letterSpacing: "0.08em",
          }}
        >
          SDK REFERENCE
        </div>

        <div
          style={{
            display: "flex",
            flexDirection: "column",
            marginTop: "auto",
            marginBottom: "auto",
            maxWidth: "80%",
            paddingTop: "24px",
            paddingBottom: "24px",
          }}
        >
          <p
            style={{
              margin: 0,
              fontFamily: "Rethink Sans",
              fontSize: "68px",
              fontWeight: 600,
              lineHeight: 1.1,
              letterSpacing: "-0.02em",
              color: cream,
              lineClamp: 2,
            }}
          >
            {title}
          </p>
          <p
            style={{
              margin: 0,
              marginTop: "18px",
              fontFamily: "Rethink Sans",
              fontSize: "30px",
              lineHeight: 1.35,
              color: sand100,
              lineClamp: 2,
            }}
          >
            {description ?? "Durable execution for agent workflows."}
          </p>
        </div>

        <div
          style={{
            display: "flex",
            flexDirection: "row",
            alignItems: "center",
            justifyContent: "space-between",
            width: "100%",
            color: orange50,
          }}
        >
          <KitaruWordmark height={40} />
          <p
            style={{
              margin: 0,
              fontFamily: "JetBrains Mono",
              fontSize: "18px",
              fontWeight: 500,
              letterSpacing: "0.08em",
              color: sand100,
            }}
          >
            SDKDOCS.KITARU.AI
          </p>
        </div>
      </div>
    </div>
  );
}

export const revalidate = false;

// The same Google Fonts the site itself loads via next/font, as static TTFs so
// the image renderer can embed them at build time.
const fontsDir = join(process.cwd(), "app/og/fonts");

async function loadFonts() {
  const files = [
    { name: "Rethink Sans", file: "RethinkSans-Regular.ttf", weight: 400 },
    { name: "Rethink Sans", file: "RethinkSans-SemiBold.ttf", weight: 600 },
    { name: "JetBrains Mono", file: "JetBrainsMono-Medium.ttf", weight: 500 },
  ];
  return Promise.all(
    files.map(async ({ name, file, weight }) => ({
      name,
      weight,
      data: await readFile(join(fontsDir, file)),
    })),
  );
}

export async function GET(
  _req: Request,
  { params }: RouteContext<"/og/docs/[...slug]">,
) {
  const { slug } = await params;
  const page = source.getPage(slug.slice(0, -1));
  if (!page) notFound();

  return new ImageResponse(
    <KitaruOgImage
      title={page.data.title}
      description={page.data.description}
    />,
    {
      width: 1200,
      height: 630,
      format: "webp",
      fonts: await loadFonts(),
    },
  );
}

export function generateStaticParams() {
  return source.getPages().map((page) => ({
    lang: page.locale,
    slug: getPageImage(page).segments,
  }));
}
