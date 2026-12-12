{{- /* Markdown output (index.md): a hint becomes a GitHub-style alert. */ -}}
{{- $kind := index (dict "info" "NOTE" "success" "TIP" "warning" "WARNING" "danger" "CAUTION") (or (.Get 0) "info") | default "NOTE" -}}
> [!{{ $kind }}]
{{ range split (.Inner | strings.TrimSpace) "\n" }}> {{ . }}
{{ end }}
