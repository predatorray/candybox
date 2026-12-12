# Candybox documentation site

The Candybox user manual / project website. It is built with [Hugo](https://gohugo.io) and the
[hugo-book](https://github.com/alex-shpak/hugo-book) theme, and published to GitHub Pages at
**https://predatorray.github.io/candybox/** by the
[`docs.yml`](../.github/workflows/docs.yml) GitHub Actions workflow on every push to `main` that
touches `docs/`.

## Layout

```
docs/
├── config.toml              # Hugo site configuration (incl. module mounts for npm fonts)
├── package.json             # React, MUI and fonts for the home page (npm ci)
├── assets/
│   ├── _custom.scss         # brand theme for the manual pages (overrides hugo-book's)
│   └── js/home/             # the home page: a React + MUI app bundled by Hugo's js.Build
├── layouts/
│   ├── home.html            # home page shell: mounts the React app, no-JS fallback
│   └── _partials/           # GTM + fonts (docs/inject/head), manual top bar, home helpers
├── content/
│   ├── _index.md            # home page: its front matter holds all the home page copy
│   └── docs/                # the manual; this section becomes the left sidebar
│       ├── getting-started/
│       ├── installation/
│       ├── architecture/
│       ├── client/
│       ├── s3-gateway/
│       ├── operations/
│       └── reference/
└── themes/
    └── hugo-book/           # theme, vendored as a git submodule
```

To add a page, drop a markdown file (with a `title` and `weight` front matter) into the right folder
under `content/docs/`. The sidebar order follows `weight`.

## Home page and brand theme

The home page is a React app built with [MUI](https://mui.com/) components. Hugo bundles it itself
with [`js.Build`](https://gohugo.io/functions/js/build/) (esbuild) from `assets/js/home/`, resolving
`react` and `@mui/material` from `docs/node_modules`, so there is no separate JavaScript build step.

- **Copy** lives in the `home:` front matter of `content/_index.md`; editing text, links, features
  or code samples needs no JavaScript. Internal links (starting with `/`) are checked at build time,
  and `%release%` expands to `params.candyboxRelease`. The rules are in a comment in that file.
- **Look**: the MUI theme is `assets/js/home/theme.js`; sections are in `assets/js/home/sections/`.
- The Markdown body of `content/_index.md` is what visitors without JavaScript see.

The manual pages keep the hugo-book layout, restyled with the same palette and fonts in
`assets/_custom.scss` (light and dark). Inter and JetBrains Mono are self-hosted from the
`@fontsource-variable` npm packages, mounted under `assets/fonts/` in `config.toml`.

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
