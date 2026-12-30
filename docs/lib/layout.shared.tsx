import type { BaseLayoutProps } from "fumadocs-ui/layouts/shared";
import { KITARU_WORDMARK_PATHS, KITARU_WORDMARK_VIEWBOX } from "@/lib/wordmark";

export const gitConfig = {
  user: "zenml-io",
  repo: "kitaru",
  branch: "develop",
};

export function baseOptions(): BaseLayoutProps {
  return {
    nav: {
      title: (
        <span className="nav-title inline-flex items-center">
          <svg
            height="24"
            viewBox={KITARU_WORDMARK_VIEWBOX}
            fill="none"
            xmlns="http://www.w3.org/2000/svg"
            role="img"
            aria-label="Kitaru"
          >
            {KITARU_WORDMARK_PATHS.map((d) => (
              <path key={d.slice(0, 24)} d={d} fill="currentColor" />
            ))}
          </svg>
        </span>
      ),
      url: "/",
    },
    githubUrl: `https://github.com/${gitConfig.user}/${gitConfig.repo}`,
  };
}
