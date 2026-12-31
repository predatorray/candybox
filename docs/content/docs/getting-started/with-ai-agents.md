---
title: 'Build on Candybox with AI coding agents'
linkTitle: Build with AI agents
description: Point a chat or coding agent at the agent-readable Candybox docs, with ready-made prompts for learning Candybox and building an application on it.
weight: 3
---

# Build with AI agents

Many people now learn a new system by asking an AI agent, and have a coding agent write the
integration. This page shows how to do that with Candybox so the agent works from the documentation
instead of guessing.

Candybox is a young project. A model's training data says little or nothing about it, so an agent
that answers from memory tends to invent APIs or treat Candybox as if it were MinIO or AWS S3. The fix
is to give the agent the documentation, in a form it can read.

## What agents can read

The manual is published for agents as well as for people:

- **[`llms.txt`](https://www.predatorray.me/candybox/llms.txt)** is the starting point: a Markdown
  index of every page with a one-line summary, following the [llms.txt](https://llmstxt.org)
  convention.
- **Markdown pages.** Append `index.md` to any page URL to get its full text without HTML or
  scripts, for example
  [`/docs/architecture/index.md`](https://www.predatorray.me/candybox/docs/architecture/index.md).
  Each HTML page also announces its copy with `<link rel="alternate" type="text/markdown">`.
- **Design and operations documents.**
  [`DESIGN.md`](https://raw.githubusercontent.com/predatorray/candybox/main/DESIGN.md) and
  [`OPERATIONS.md`](https://raw.githubusercontent.com/predatorray/candybox/main/OPERATIONS.md)
  cover the internals: record formats, fencing, compaction and failure modes. `llms.txt` lists them
  under "Optional".
- **S3 compatibility notes.**
  [`compat/s3-tests/README.md`](https://raw.githubusercontent.com/predatorray/candybox/main/compat/s3-tests/README.md)
  says which S3 operations work, which do not, and how that is measured.
- **[DeepWiki](https://deepwiki.com/predatorray/candybox)** answers questions about the source code
  from an index of the repository.

A good prompt names one of these URLs and asks the agent to cite the pages it used. Agents with web
access will fetch them; for one without, paste the `index.md` pages it needs into the conversation.

## Ask a chat agent

The prompts below work in any chat agent that can browse. The links open them in Claude, ChatGPT
or Perplexity with the prompt already filled in; some apps send it right away, so the prompts ask
for your details in the conversation instead of leaving blanks to fill in.

**Understand how Candybox works**

{{< agent-prompt >}}
Read https://www.predatorray.me/candybox/llms.txt and the Candybox documentation pages it links to (start with Concepts & architecture). Then explain how Candybox works: where object bytes and the LSM index are stored in Apache BookKeeper, how partitions and fenced ownership keep writes consistent, what it does well, and its current limitations. Cite the pages you used.
{{< /agent-prompt >}}

**Decide whether it fits your workload**

{{< agent-prompt >}}
Read https://www.predatorray.me/candybox/llms.txt and the pages it links to about architecture, the S3 gateway and operations, plus https://raw.githubusercontent.com/predatorray/candybox/main/compat/s3-tests/README.md. Then ask me about my workload: what I store, how much data, how it is read and written, and which S3 features I rely on. Once I answer, tell me which Candybox features help, which S3 features I would miss, and what I would have to operate (ZooKeeper, BookKeeper, nodes). Cite the pages you used and say plainly where the documentation does not answer my question.
{{< /agent-prompt >}}

**Plan the integration before writing code**

{{< agent-prompt >}}
Read https://www.predatorray.me/candybox/llms.txt, then the Quick start, S3 gateway and Installation pages it links to. Then ask me what my application is written in and what it needs to store. Once I answer, propose a plan for storing that data in Candybox: whether to use an S3 SDK against the gateway or the Java client, the configuration my application needs, how to run Candybox locally and in CI, and the pitfalls to watch for. Cite the pages you used.
{{< /agent-prompt >}}

## Build with a coding agent

Coding agents such as Claude Code, OpenAI Codex, Cursor or GitHub Copilot work inside your
repository. The prompts below don't depend on any particular agent: paste one into the agent and
replace the parts in angle brackets.

**Add Candybox storage to an application**

```text
Add object storage to this project using Candybox through its S3-compatible gateway.

Before writing code, read https://www.predatorray.me/candybox/llms.txt and the pages it links
to for the S3 gateway and installation. Do not rely on what you remember about Candybox.

Requirements:
- Use the standard AWS S3 SDK for <language>, configured with path-style addressing and an
  endpoint URL taken from configuration (environment variable S3_ENDPOINT); never hard-code it.
- Read the access key and secret from configuration as well.
- Store <what> under keys shaped like <prefix>/<id>, and add <upload / download / list /
  delete> operations with tests.
- Only use S3 features the compatibility notes list as supported
  (https://raw.githubusercontent.com/predatorray/candybox/main/compat/s3-tests/README.md).
  If you need something that is not supported, stop and tell me.
```

**Run Candybox locally and in tests**

```text
Set up Candybox for local development and automated tests in this project.

Read https://www.predatorray.me/candybox/llms.txt and the pages about installation and the
S3 gateway first, and https://raw.githubusercontent.com/predatorray/candybox/main/README.md
(section "Use Candybox in your CI").

- Use the zetaplusae/candybox:latest-standalone image: one container with the whole stack and
  an S3 endpoint on port 9711. It is for development and testing only and its data is
  deleted when the container stops, so do not use it for anything else.
- Add it to <docker-compose.yml / the test setup with Testcontainers / the CI workflow as a
  service container>, creating the bucket <name> with CANDYBOX_S3_INITIAL_BUCKETS.
- Wait for the container's health check before tests run.
- Point the application's S3 endpoint, access key and secret at it through configuration.
```

**Use what only Candybox does**

Candybox keeps keys sorted, so it can do some things cheaply that plain S3 cannot: bounded and
reverse-order range scans, zero-copy copy and rename, and deleting a whole key range at once. These
are available through the Java client and the `candybox` CLI.

```text
This project stores <what> in Candybox. Read https://www.predatorray.me/candybox/llms.txt,
then the Command-line client and Installation pages it links to, which describe the Java
client (CandyboxClient).

<Describe the job, for example: "list the newest 100 events for a device without scanning
the whole prefix", or "move a finished upload to its final key without copying the bytes">.

Explain which Candybox operation fits, show how to call it from the Java client, and add
tests that run against the zetaplusae/candybox:latest-standalone image. Cite the pages you
used.
```

## Give your project lasting context

Coding agents read an instructions file at the root of your repository, such as `AGENTS.md`,
`CLAUDE.md` or `.github/copilot-instructions.md`, depending on the agent. Adding a short section to
it saves repeating the same context in every prompt:

```markdown
## Object storage: Candybox

- Objects are stored in Candybox (https://www.predatorray.me/candybox/) through its
  S3-compatible gateway. Use the AWS S3 SDK with path-style addressing; the endpoint, access
  key and secret come from configuration.
- Before changing storage code, read https://www.predatorray.me/candybox/llms.txt and the
  pages it links to. Do not rely on memory: Candybox is not MinIO or AWS S3.
- Supported S3 features:
  https://raw.githubusercontent.com/predatorray/candybox/main/compat/s3-tests/README.md
- Local development and tests use the zetaplusae/candybox:latest-standalone image (S3 on port
  9711). It is not a production deployment.
```

## Check the agent's work

- **Ask for citations.** An answer that names the pages it used is easy to check. One that doesn't
  may be filling gaps from memory.
- **Check S3 features against the compatibility notes.** The gateway implements a tested subset of
  S3. It supports path-style addressing only, and features such as versioning, server-side
  encryption, lifecycle rules and bucket policies are not implemented yet. Unimplemented requests
  return `501 NotImplemented`, so an agent's code that relies on one fails at runtime, not at
  compile time.
- **Keep the standalone image out of production.** It runs every component in one container with
  throwaway data. For a real deployment, follow [Operations]({{< relref "/docs/operations" >}}).
- **Run the code.** Have the agent's tests run against the standalone image, as in the
  [quick start]({{< relref "quickstart" >}}), rather than trusting code that has only been read.
