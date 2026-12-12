{{- /* Markdown output (index.md): one labelled section per tab. */ -}}
**{{ .Get 0 }}**

{{ .Inner | strings.TrimSpace }}

