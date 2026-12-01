import { existsSync, statSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { defineConfig } from "vitepress";
import type MarkdownIt from "markdown-it";

const repo = "https://github.com/Tickcast/tickcast";
const docsDir = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const repoDir = path.resolve(docsDir, "..");

// GitHub Pages serves a project site under /<repository>/. A site on its own
// domain is built with SITE_BASE=/.
const base = process.env.SITE_BASE ?? "/tickcast/";

// Files outside docs/ that have a page on the site.
const pages: Record<string, string> = {
  "clients/js": "clients/js.md",
  "clients/js/README.md": "clients/js.md",
};

/**
 * The Markdown in docs/ is also read on GitHub, so it links to the rest of
 * the repository with relative paths such as ../deploy/helm/tickcast. On the
 * site those become links to the file on GitHub, or to its page on the site
 * when it has one. A link to a file that does not exist fails the build.
 */
function repositoryLinks(md: MarkdownIt) {
  md.core.ruler.push("tickcast_repository_links", (state) => {
    const page: string | undefined = state.env.path;
    if (!page) return;
    for (const block of state.tokens) {
      if (block.type === "html_block" && /@include:/.test(block.content)) {
        throw new Error(`${page}: an include was not found: ${block.content.trim()}`);
      }
      for (const token of block.children ?? []) {
        if (token.type !== "link_open") continue;
        const href = token.attrGet("href");
        if (!href || /^([a-z][a-z0-9+.-]*:|#|\/)/i.test(href)) continue;
        const [target, hash] = href.split("#", 2);
        const file = path.resolve(path.dirname(page), decodeURI(target));
        const fragment = hash ? `#${hash}` : "";
        const inDocs = file.startsWith(docsDir + path.sep);
        if (inDocs && !file.includes(`${path.sep}node_modules${path.sep}`)) {
          // A path such as ../../docs/protocol.md leaves docs/ and comes back;
          // the page's URL has one level less, so shorten it. VitePress
          // checks that the page exists.
          const to = path.relative(path.dirname(page), file).split(path.sep).join("/");
          token.attrSet("href", (to.startsWith(".") ? to : `./${to}`) + fragment);
          continue;
        }
        const rel = path.relative(repoDir, file).split(path.sep).join("/");
        if (rel.startsWith("..") || !existsSync(file)) {
          throw new Error(`${page}: link to a missing file: ${href}`);
        }
        const sitePage = pages[rel.replace(/\/$/, "")];
        if (sitePage) {
          const to = path.relative(path.dirname(page), path.join(docsDir, sitePage));
          token.attrSet("href", to.split(path.sep).join("/") + fragment);
          continue;
        }
        const kind = statSync(file).isDirectory() ? "tree" : "blob";
        token.attrSet("href", `${repo}/${kind}/main/${rel}${fragment}`);
      }
    }
  });
}

export default defineConfig({
  title: "Tickcast",
  description:
    "Self-hosted realtime WebSocket gateway in a single binary, for feeds where one update goes to a very large audience.",
  lang: "en",
  base,
  cleanUrls: true,
  srcExclude: ["package.json"],
  head: [
    ["link", { rel: "icon", type: "image/svg+xml", href: `${base}logo-mark.svg` }],
    ["meta", { name: "theme-color", content: "#ff5a1f" }],
    ["meta", { property: "og:type", content: "website" }],
    ["meta", { property: "og:title", content: "Tickcast" }],
    [
      "meta",
      {
        property: "og:description",
        content: "Self-hosted realtime WebSocket gateway in a single binary.",
      },
    ],
  ],
  // The logos live in the repository's assets/, which the README uses too.
  vite: { publicDir: path.join(repoDir, "assets") },
  markdown: { config: repositoryLinks },
  themeConfig: {
    logo: { light: "/logo-light.svg", dark: "/logo-dark.svg", alt: "Tickcast" },
    siteTitle: false,
    nav: [
      { text: "Docs", link: "/getting-started", activeMatch: "^/(?!benchmarks)[a-z]" },
      { text: "Benchmarks", link: "/benchmarks" },
      { text: "Changelog", link: `${repo}/blob/main/CHANGELOG.md` },
    ],
    sidebar: [
      {
        text: "Start",
        items: [
          { text: "Getting started", link: "/getting-started" },
          { text: "Configuration", link: "/configuration" },
        ],
      },
      {
        text: "Guides",
        items: [
          { text: "Deploying", link: "/deploy" },
          { text: "Migrate from Pusher", link: "/migrate-from-pusher" },
          { text: "Pusher compatibility", link: "/pusher" },
          { text: "JavaScript client", link: "/clients/js" },
        ],
      },
      {
        text: "Reference",
        items: [
          { text: "Protocol", link: "/protocol" },
          { text: "Benchmarks", link: "/benchmarks" },
        ],
      },
    ],
    socialLinks: [{ icon: "github", link: repo }],
    search: { provider: "local" },
    outline: { level: [2, 3] },
    editLink: {
      pattern: `${repo}/edit/main/docs/:path`,
      text: "Edit this page on GitHub",
    },
    footer: {
      message: "Released under the Apache-2.0 licence.",
    },
  },
});
