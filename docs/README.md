# Candybox documentation site

The Candybox user manual / project website. It is built with [Hugo](https://gohugo.io) and the
[hugo-book](https://github.com/alex-shpak/hugo-book) theme, and published to GitHub Pages at
**https://www.predatorray.me/candybox/** by the
[`docs.yml`](../.github/workflows/docs.yml) GitHub Actions workflow on every push to `main` that
touches `docs/`.

## Layout

```
docs/
├── config.toml              # Hugo site configuration (incl. module mounts for npm fonts)
├── package.json             # React, MUI and fonts for the home page (npm ci)
├── assets/
│   ├── _custom.scss         # brand theme for the manual pages (overrides hugo-book's)
│   ├── js/home/             # the home page: a React + MUI app bundled by Hugo's js.Build
│   └── js/chatbot/          # "Ask about Candybox", the on-device chat assistant
├── layouts/
│   ├── home.html            # home page shell: mounts the React app, no-JS fallback
│   ├── home.llms.txt        # /llms.txt, the documentation index for agents
│   ├── all.markdown.md      # index.md, the Markdown copy of each page
│   ├── robots.txt           # /robots.txt: allows all crawlers, points at the sitemap
│   ├── _markup/, _shortcodes/  # headings and images; Markdown variants of code blocks, tabs
│   │                        # and hints for index.md
│   └── _partials/           # GTM + fonts (docs/inject/head), manual top bar, home helpers,
│                            # the chat assistant's loader (site/chatbot.html)
├── content/
│   ├── _index.md            # home page: its front matter holds all the home page copy
│   └── docs/                # the manual; this section becomes the left sidebar
│       ├── getting-started/
│       ├── installation/
│       ├── architecture/
│       ├── comparison/          # Candybox vs MinIO, Garage, SeaweedFS and Ceph
│       ├── client/
│       ├── s3-gateway/
│       ├── guides/          # one task per page: S3 server for tests, rename and prefix delete
│       ├── operations/
│       └── reference/
├── tests/chatbot/           # unit tests for the chat assistant (npm test)
└── themes/
    └── hugo-book/           # theme, vendored as a git submodule
```

To add a page, drop a markdown file into the right folder under `content/docs/` with this front matter:

- `title`: the page's `<title>`, which is what search results show. Say what the page covers in the
  words someone would search for, in at most about 60 characters. " • Candybox" is appended unless
  the title already contains the name.
- `linkTitle`: the short name for the sidebar, breadcrumbs and `llms.txt`.
- `description`: one or two sentences, 110 to 160 characters. It is the `<meta name="description">`
  and the page's summary in `llms.txt`.
- `weight`: the position in the sidebar.

## Home page and brand theme

The home page is a React app built with [MUI](https://mui.com/) components. Hugo bundles it itself
with [`js.Build`](https://gohugo.io/functions/js/build/) (esbuild) from `assets/js/home/`, resolving
`react` and `@mui/material` from `docs/node_modules`, so there is no separate JavaScript build step.

- **Copy** lives in the `home:` front matter of `content/_index.md`; editing text, links, features
  or code samples needs no JavaScript. Internal links (starting with `/`) are checked at build time,
  and `%release%` expands to `params.candyboxRelease`. The rules are in a comment in that file.
- **Look**: the MUI theme is `assets/js/home/theme.js`; sections are in `assets/js/home/sections/`.
- The Markdown body of `content/_index.md` is rendered inside `#root` for visitors without JavaScript
  and agents that read the HTML; React replaces it when the app mounts.

The manual pages keep the hugo-book layout, restyled with the same palette and fonts in
`assets/_custom.scss` (light and dark). Inter and JetBrains Mono are self-hosted from the
`@fontsource-variable` npm packages, mounted under `assets/fonts/` in `config.toml`.

## Agent-readable docs

Besides the HTML, the build writes two outputs for language models and agents (`[outputFormats]`
in `config.toml`):

- **`index.md` next to every page's `index.html`**, for example `/docs/architecture/index.md`. It is
  the page source with shortcodes rendered and links made absolute (page links point at the other
  pages' `index.md`). Each HTML page advertises it with
  `<link rel="alternate" type="text/markdown">`. The template is `layouts/all.markdown.md`; the
  hugo-book shortcodes the manual uses (`tabs`, `tab`, `hint`) and fenced code blocks have Markdown
  variants in `layouts/_shortcodes/*.markdown.md` and `layouts/_markup/render-codeblock.markdown.md`.
  Give a new hugo-book shortcode a Markdown variant too, or it ends up as HTML in `index.md`.
- **`/llms.txt`** ([llmstxt.org](https://llmstxt.org)): a Markdown index linking every manual page's
  `index.md` with its `description`, in sidebar order, plus the design and operations documents from
  the repository under "Optional". The template is `layouts/home.llms.txt`.

- **Provenance in `index.md`**: the template adds a blockquote under the H1 with the canonical page
  URL, last-updated date, release and the `llms.txt` URL, generated from the page itself, so the
  source keeps one copy of the content.
- **HTML hints**: every page has `<link rel="llms-txt">` in the head (`inject/head.html`), and
  manual pages end with a line linking their Markdown copy and `llms.txt` (`inject/content-after.html`).

## Search engines

- **One URL per page.** The site is served from `www.predatorray.me`; `predatorray.github.io` redirects
  there. Canonical links, `og:url`, JSON-LD and the sitemap are built from the base URL, which must be
  the `https://` one: `baseURL` in `config.toml` for local builds, and the Docs workflow rewrites the
  scheme of the URL that GitHub Pages reports. Link to the `https://www.predatorray.me/candybox/` URLs
  from READMEs and package pages too.
- `/robots.txt` (`layouts/robots.txt`) allows all crawlers, AI crawlers included, and lists the
  sitemap. Crawlers only read `robots.txt` at the root of a host, so they never see this one while the
  site is under `/candybox/`. The sitemap has to be submitted in Google Search Console and Bing
  Webmaster Tools, or listed in the `robots.txt` of the repository that publishes
  `www.predatorray.me`.
- `/sitemap.xml` is Hugo's. Taxonomy pages are disabled (`disableKinds` in `config.toml`), so it lists
  content pages only.
- JSON-LD comes from `layouts/_partials/site/jsonld.html`: `SoftwareApplication` and `WebSite` on the
  home page, `TechArticle` and `BreadcrumbList` on every other page. It reads front matter and
  `params`, so new pages need nothing extra.
- Share cards (Open Graph and `twitter:card`) use `static/social-preview.png` on every page. If its size
  or text changes, update the `og:image` tags in `inject/head.html`.
- SVG diagrams get `width` and `height` from the file (`_markup/render-image.html`), so the page does
  not jump while they load. Keep those attributes on the `<svg>` element when exporting a diagram.

The "Ask Claude / ChatGPT / Perplexity" badges in the root `README.md` send a prompt that points at
`llms.txt`, so keep its URL stable.

## Chat assistant

Every page has an "Ask about Candybox" button in the bottom-right corner, in browsers that ship
the built-in [Prompt API](https://github.com/webmachinelearning/prompt-api) (`LanguageModel`). The
model runs on the visitor's device; no question leaves the browser, and the site needs no backend.

- **Where it shows.** A few bytes of inline script in `layouts/_partials/site/chatbot.html` load
  the assistant only when `window.LanguageModel` exists, and the assistant adds its button only
  when `LanguageModel.availability()` reports a model that is available or can be downloaded. It
  is a feature probe, never a browser check. If the model then fails to load, the button is
  removed again (a chat that is already open shows the error instead). Turn the assistant off with `params.chatbot.enabled = false` in `config.toml`,
  or on one page with `chatbot: false` in its front matter.
- **Getting the model ready.** An installed model is loaded in the background once the page is
  idle. A model that is not on the device yet is never downloaded without asking: the chat panel
  explains that it is a one-time download of a few gigabytes (and that the browser needs about
  22 GB of free disk space), with "Download the model" and "Not now" buttons. Clicks, key presses
  and questions download nothing until the visitor allows it; a question asked before that waits
  and is answered once the model is ready. The answer is remembered in `localStorage`, so the
  visitor is asked once per site, and a download the browser paused resumes on their next click.
  The button shows a progress ring and the panel a progress bar while the model downloads, and a
  question that is waiting for the model shows the same progress in its reply bubble.
- **Knowledge.** Answers come only from this site: the assistant fetches `/llms.txt` and the
  same-origin `index.md` pages it lists (the "Optional" GitHub links are skipped), splits them at
  headings, and puts the best-matching sections (BM25) into each prompt, numbered. The model cites
  them as `[1]`, which the chat shows as footnote markers linking to the section, with a matching
  numbered "From the docs" list under the answer. New manual pages are picked up automatically through `llms.txt`.
- **Staying on topic** (`assets/js/chatbot/guard.js`). Questions over 600 characters, and questions
  that share no word with the docs, are refused before the model runs. A second, few-shot session
  then classifies each question as on or off topic, with a JSON schema response constraint. The
  answering session's system prompt confines it to the doc excerpts and has it reply `OFF_TOPIC`
  to anything else. Answers are capped in length.
- **Injection.** Untrusted text is encoded, never filtered with patterns. In the answer prompt,
  every `&`, `<` and `>` of the question, earlier turns, page titles and doc excerpts is escaped
  as an entity, so nothing can open or close the `<docs>`, `<conversation>` or `<question>`
  blocks; the gate's fields are JSON string literals. The model's Markdown is rendered into text
  nodes and elements built with DOM calls (never `innerHTML`), and only http(s) and site links
  are kept. The icons are built with `createElementNS` too.
- **Conversation.** The conversation lasts for the browser tab (`sessionStorage`), so it follows
  the visitor from page to page. Each question runs in a fresh clone of the base session, with
  the last two answered turns included for follow-up questions.

Run the unit tests with `npm test` in `docs/`. They use hand-written fakes of the Prompt API and
the DOM. To try the assistant, use a browser with the Prompt API enabled (for example Chrome on a
device that meets its hardware requirements) against `hugo server`.

## Prerequisites

- **Hugo extended**, version **0.158.0 or newer** (the theme requires it). Install from
  <https://gohugo.io/installation/>.
- **Node.js 20 or newer** with npm, to install the home page's front-end dependencies.
- The theme submodule. After cloning the repo:

  ```bash
  git submodule update --init docs/themes/hugo-book
  ```

  (A fresh clone can also use `git clone --recurse-submodules`.)

## Preview locally

```bash
cd docs
npm ci               # once, and again whenever package-lock.json changes
hugo server          # live-reloading preview at http://localhost:1313/candybox/
```

## Build

```bash
cd docs
npm ci
hugo --gc --minify   # output written to docs/public/
```

`docs/public/` is generated output and `docs/node_modules/` holds npm packages; both are git-ignored.

## Social preview card

`static/social-preview.png` (1280×640) is the share image for links to the site and the GitHub
repository's social preview. It is rendered from `social-preview/social-preview.html`, which uses
the same fonts and colours as the home page. To change it, edit the HTML and re-render from `docs/`:

```bash
npm ci && npm install --no-save playwright && npx playwright install chromium
node social-preview/render.cjs
```

GitHub does not read it from the repository: upload the PNG by hand under the repository's
Settings → General → Social preview.

## Analytics

The published site loads Google Tag Manager. The container ID is not stored in the
repository: the Docs workflow reads the `GTM_CONTAINER_ID` repository variable (Settings →
Secrets and variables → Actions → Variables) and passes it to Hugo as `HUGO_PARAMS_GTMID`,
which sets `params.gtmID`. The overrides in `layouts/_partials/docs/inject/` then add the GTM
snippet to every page. If the variable is unset or is not a `GTM-…` ID, no tag is emitted.

Google Analytics (GA4) and any other tags are configured inside the GTM container, so changing
them needs no site rebuild. Do not also load GA4 directly on the site, or page views are
counted twice. To check the tag locally:

```bash
HUGO_PARAMS_GTMID=GTM-XXXXXXX hugo --gc --minify
grep -o 'googletagmanager.com/[a-z/.]*' public/index.html
```

`hugo server` runs in development mode and never emits the tag.
