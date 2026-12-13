{{- /* Markdown output (index.md) of agent-prompt.html: the prompt as a text block, then the links. */ -}}
{{- $prompt := .Inner | strings.TrimSpace -}}
{{- $q := replace ($prompt | urlquery) "+" "%20" }}
```text
{{ $prompt }}
```

Open in: [Claude](https://claude.ai/new?q={{ $q }}) · [ChatGPT](https://chatgpt.com/?q={{ $q }}) · [Perplexity](https://www.perplexity.ai/search?q={{ $q }})
