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

The published site can load Google Tag Manager and Google Analytics (GA4). Neither ID is
stored in the repository: the Docs workflow reads them from repository variables (Settings →
Secrets and variables → Actions → Variables) and passes them to Hugo as environment variables.

| Repository variable | Example | Hugo env var / setting | Rendered by |
|---|---|---|---|
| `GTM_CONTAINER_ID` | `GTM-XXXXXXX` | `HUGO_PARAMS_GTMID` → `params.gtmID` | `layouts/_partials/docs/inject/` |
| `GA_MEASUREMENT_ID` | `G-XXXXXXXXXX` | `HUGO_SERVICES_GOOGLEANALYTICS_ID` → `services.googleAnalytics.ID` | Hugo's built-in GA4 template |

Each is optional; an unset variable emits nothing (and a GTM ID that is not `GTM-…` is
ignored). If the GTM container already fires a GA4 tag for the measurement ID, leave
`GA_MEASUREMENT_ID` unset, or page views are counted twice. To check the tags locally:

```bash
HUGO_PARAMS_GTMID=GTM-XXXXXXX HUGO_SERVICES_GOOGLEANALYTICS_ID=G-XXXXXXXXXX hugo --gc --minify
grep -o 'googletagmanager.com/[a-z/.]*' public/index.html
```

`hugo server` runs in development mode and never emits the tags.
