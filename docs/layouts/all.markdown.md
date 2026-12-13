{{- /*
  The `markdown` output format (config.toml): index.md next to each page's index.html, for agents
  and other tools that read Markdown better than HTML. It is the page source with shortcodes
  rendered (Markdown variants in _shortcodes/*.markdown.md and _markup/render-codeblock.markdown.md)
  and links rewritten to absolute URLs, so the file stands on its own wherever it is read.
*/ -}}
{{- $root := "/" | relURL -}}
{{- $abs := "/" | absURL -}}
{{- $body := .RenderShortcodes -}}
{{- /* Site links to pages ("/candybox/docs/x/#anchor") point at the page's Markdown copy. */ -}}
{{- $body = replaceRE (printf `\]\(%s((?:[^)\s#?]*/)?)(#[^)\s]*)?\)` $root) (printf `](%s${1}index.md${2})` $abs) $body -}}
{{- /* Any other site path ("/candybox/logo.svg") becomes absolute. */ -}}
{{- $body = replaceRE (printf `\]\(%s` $root) (printf `](%s` $abs) $body -}}
{{- /* Page-relative paths ("diagram.svg") resolve against the page. */ -}}
{{- $body = replaceRE `\]\((?:\./)?([A-Za-z0-9_][^)\s:]*)\)` (printf `](%s${1})` .Permalink) $body -}}
{{- $body = replaceRE `\n{3,}` "\n\n" $body | strings.TrimSpace -}}
{{- /*
  Provenance for agents, as a blockquote under the H1 so the file stays plain Markdown. It is
  generated here from the page itself, so the source has a single copy of the content.
*/ -}}
{{- $heading := printf "# %s" .Title -}}
{{- with findRE `^# [^\n]*` $body 1 -}}
  {{- $heading = index . 0 -}}
  {{- $body = strings.TrimPrefix $heading $body | strings.TrimSpace -}}
{{- end -}}
{{- $meta := slice (printf "Canonical page: %s" .Permalink) -}}
{{- with .Lastmod }}{{ if not .IsZero }}{{ $meta = $meta | append (printf "Last updated: %s" (.Format "2006-01-02")) }}{{ end }}{{ end -}}
{{- $meta = $meta | append (printf "Candybox release: %s" (string site.Params.candyboxRelease)) (printf "Documentation index: %s" (site.Home.OutputFormats.Get "llms").Permalink) -}}
{{ $heading }}

> {{ delimit $meta " · " }}

{{ $body }}
