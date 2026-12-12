# Candybox documentation site

The Candybox user manual / project website. It is built with [Hugo](https://gohugo.io) and the
[hugo-book](https://github.com/alex-shpak/hugo-book) theme, and published to GitHub Pages at
**https://predatorray.github.io/candybox/** by the
[`docs.yml`](../.github/workflows/docs.yml) GitHub Actions workflow on every push to `main` that
touches `docs/`.

## Layout

```
docs/
├── config.toml              # Hugo site configuration
├── content/
│   ├── _index.md            # landing page (https://predatorray.github.io/candybox/)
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

## Prerequisites

- **Hugo extended**, version **0.158.0 or newer** (the theme requires it). Install from
  <https://gohugo.io/installation/>.
- The theme submodule. After cloning the repo:

  ```bash
  git submodule update --init docs/themes/hugo-book
  ```

  (A fresh clone can also use `git clone --recurse-submodules`.)

## Preview locally

```bash
cd docs
hugo server          # live-reloading preview at http://localhost:1313/candybox/
```

## Build

```bash
cd docs
hugo --gc --minify   # output written to docs/public/
```

`docs/public/` is generated output and is git-ignored.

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
