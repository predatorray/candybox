---
title: 'Candybox guides: S3 for tests, rename and prefix delete'
linkTitle: Guides
description: 'Task guides for Candybox: run a local S3 server for integration tests, and rename objects or delete whole prefixes without copying or listing data.'
weight: 55
bookCollapseSection: true
---

# Guides

Each guide covers one task from start to finish, with commands you can paste.

- **[Run a local S3 server for integration tests]({{< relref "s3-server-for-tests" >}})**: one
  container that speaks S3, set up for Docker Compose, GitHub Actions and Testcontainers, and what to
  change when it replaces a MinIO container.
- **[Rename objects and delete prefixes without copying data]({{< relref "rename-and-delete-prefixes" >}})**:
  why these are slow on S3, and how to do them in Candybox in milliseconds.
