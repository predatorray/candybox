---
title: 'Local S3 server for integration tests with Docker'
linkTitle: S3 server for tests
description: 'Run an S3-compatible test server in one container, with working setups for Docker Compose, GitHub Actions and Testcontainers, and for replacing MinIO.'
weight: 1
---

# Run a local S3 server for integration tests

The `zetaplusae/candybox:{{< param "candyboxRelease" >}}-standalone` image is an S3-compatible server
in a single container. It starts in a few seconds, creates the buckets you name before it reports
healthy, and forgets everything when it stops, so each test run begins with empty buckets.

> [!WARNING]
> The `-standalone` image is for development and testing only. It keeps one copy of the data and
> deletes it on shutdown. To store data you need, run a
> [cluster]({{< relref "/docs/getting-started/quickstart" >}}).

## Start it with Docker

```bash
docker run -d -p 9711:9711 -e CANDYBOX_S3_INITIAL_BUCKETS=test-bucket \
  zetaplusae/candybox:{{< param "candyboxRelease" >}}-standalone
```

Then point any S3 client at it:

```bash
export AWS_ENDPOINT_URL=http://localhost:9711
export AWS_ACCESS_KEY_ID=candybox AWS_SECRET_ACCESS_KEY=candyboxsecret
export AWS_DEFAULT_REGION=us-east-1

echo hello | aws s3 cp - s3://test-bucket/hello.txt
aws s3 ls s3://test-bucket/
```

SDKs need path-style addressing (`forcePathStyle`, `addressing_style: path` or similar), because the
server has no per-bucket host names. Requests may be signed for any region.

## Docker Compose

The image has a health check, so `service_healthy` is enough to hold back your application until the
buckets exist:

```yaml
services:
  s3:
    image: zetaplusae/candybox:{{< param "candyboxRelease" >}}-standalone
    ports: ["9711:9711"]
    environment:
      CANDYBOX_S3_ACCESS_KEY: test
      CANDYBOX_S3_SECRET_KEY: test-secret
      CANDYBOX_S3_INITIAL_BUCKETS: uploads,exports

  app:
    build: .
    environment:
      AWS_ENDPOINT_URL: http://s3:9711
      AWS_ACCESS_KEY_ID: test
      AWS_SECRET_ACCESS_KEY: test-secret
      AWS_DEFAULT_REGION: us-east-1
    depends_on:
      s3:
        condition: service_healthy
```

## GitHub Actions

As a service container, it is ready before the first step runs:

```yaml
jobs:
  test:
    runs-on: ubuntu-latest
    services:
      s3:
        image: zetaplusae/candybox:{{< param "candyboxRelease" >}}-standalone
        ports: ["9711:9711"]
        env:
          CANDYBOX_S3_ACCESS_KEY: test
          CANDYBOX_S3_SECRET_KEY: test-secret
          CANDYBOX_S3_INITIAL_BUCKETS: test-bucket
    env:
      AWS_ENDPOINT_URL: http://localhost:9711
      AWS_ACCESS_KEY_ID: test
      AWS_SECRET_ACCESS_KEY: test-secret
      AWS_DEFAULT_REGION: us-east-1
    steps:
      - uses: actions/checkout@v4
      - run: aws s3 ls s3://test-bucket/
      # ... your test command
```

## Testcontainers

{{< tabs "testcontainers" >}}
{{% tab "Java" %}}
With `org.testcontainers:testcontainers` and the AWS SDK for Java v2:

```java
static final GenericContainer<?> S3 =
        new GenericContainer<>("zetaplusae/candybox:{{< param "candyboxRelease" >}}-standalone")
                .withExposedPorts(9711)
                .withEnv("CANDYBOX_S3_INITIAL_BUCKETS", "test-bucket")
                .waitingFor(Wait.forHealthcheck());

static { S3.start(); }

static S3Client client() {
    return S3Client.builder()
            .endpointOverride(URI.create("http://" + S3.getHost() + ":" + S3.getMappedPort(9711)))
            .forcePathStyle(true)
            .region(Region.US_EAST_1)
            .credentialsProvider(StaticCredentialsProvider.create(
                    AwsBasicCredentials.create("candybox", "candyboxsecret")))
            .build();
}
```
{{% /tab %}}
{{% tab "Python" %}}
A pytest fixture with `testcontainers` and `boto3`. Port 9712 serves the health endpoint:

```python
import boto3
import pytest
from botocore.config import Config
from testcontainers.core.container import DockerContainer
from testcontainers.core.wait_strategies import HttpWaitStrategy


@pytest.fixture(scope="session")
def s3():
    container = (
        DockerContainer("zetaplusae/candybox:{{< param "candyboxRelease" >}}-standalone")
        .with_exposed_ports(9711, 9712)
        .with_env("CANDYBOX_S3_INITIAL_BUCKETS", "test-bucket")
        .waiting_for(HttpWaitStrategy(9712, "/readyz").for_status_code(200))
    )
    with container:
        host = container.get_container_host_ip()
        yield boto3.client(
            "s3",
            endpoint_url=f"http://{host}:{container.get_exposed_port(9711)}",
            aws_access_key_id="candybox",
            aws_secret_access_key="candyboxsecret",
            region_name="us-east-1",
            config=Config(s3={"addressing_style": "path"}),
        )
```
{{% /tab %}}
{{< /tabs >}}

## Replace a MinIO container

MinIO's [repository](https://github.com/minio/minio) says that it is no longer maintained and that the
community edition is distributed as source code only. If your tests use a MinIO container as a plain
S3 endpoint, these are the settings to change:

| | MinIO | Candybox `-standalone` |
|---|---|---|
| S3 port | `9000` | `9711` |
| Access key | `MINIO_ROOT_USER` | `CANDYBOX_S3_ACCESS_KEY` (default `candybox`) |
| Secret key | `MINIO_ROOT_PASSWORD` | `CANDYBOX_S3_SECRET_KEY` (default `candyboxsecret`) |
| Command | `server /data` | none |
| Create buckets | an `mc mb` step | `CANDYBOX_S3_INITIAL_BUCKETS=uploads,exports` |
| Readiness | `/minio/health/live` on `9000` | `/readyz` on `9712`, or the image's health check |

Your tests can keep their own credentials: set the two key variables to the values they already use.

Check the features your tests need first. Candybox has no object versioning, server-side encryption,
bucket policies, lifecycle rules, CORS or Object Lock, and `CopyObject` works within one bucket only;
the [S3 gateway page]({{< relref "/docs/s3-gateway#compatibility" >}}) has the details. MinIO's own admin
API, `mc admin` and web console have no equivalent in this image.

[Issue #236](https://github.com/predatorray/candybox/issues/236) records what happened when the S3
test suites of Apache Flink, Iceberg, Paimon, Arrow and OpenDAL and of the Rust `object_store` crate
were pointed at Candybox, with each gap they found and whether it has been fixed.

## Settings

| Variable | Default | Meaning |
|---|---|---|
| `CANDYBOX_S3_INITIAL_BUCKETS` | none | Comma-separated buckets to create before the server is ready. The server exits at startup if a name is not a valid S3 bucket name (3 to 63 characters) |
| `CANDYBOX_S3_ACCESS_KEY` | `candybox` | S3 access key |
| `CANDYBOX_S3_SECRET_KEY` | `candyboxsecret` | S3 secret key |
| `CANDYBOX_S3_AUTH_ENABLED` | `true` | `false` turns signature checks off |
| `CANDYBOX_S3_REGION` | `us-east-1` | Region the server reports |
| `CANDYBOX_HEAP_OPTS` | `-Xms128m -Xmx512m` | JVM heap |

To keep the data in memory, which avoids disk writes during the tests, add
`--tmpfs /opt/candybox/data:uid=10001,gid=10001` to `docker run`. The remaining settings, and how to
run the same server without Docker, are under
[Standalone dev/test mode](https://github.com/predatorray/candybox/blob/main/OPERATIONS.md#standalone-devtest-mode)
in `OPERATIONS.md`.
