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
{{- if not (findRE `^# ` $body 1) -}}
# {{ .Title }}

{{ end -}}
{{ $body }}
