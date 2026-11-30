[s3] Allow SigV4 requests signed for any region (option), as MinIO/SeaweedFS/RustFS do

## Problem

`S3Authenticator` (`candybox-s3-gateway/.../s3/S3Authenticator.java`, around line 211) rejects any request whose credential-scope region differs from `s3.region` (default `us-east-1`):

```
400 AuthorizationHeaderMalformed: Credential scope region 'unused-region' does not match this gateway's region 'us-east-1'
```

That matches AWS, but the S3-compatible servers that downstream CI uses accept any region by default: MinIO with no region configured, SeaweedFS, RustFS, and LocalStack. Test fixtures rely on it, often with **several different regions in one suite**, so no single `s3.region` value works:

- **Apache Iceberg** `TestS3RestSigner` (7/7): the REST-signer tests sign with `us-west-2` while the rest of the suite uses `us-east-1`.
- **Apache Paimon** `paimon-s3-impl` `S3FileIOTest` (MinIO fixture): the fixture's AWS SDK v1 client signs with `unused-region`, while Hadoop S3A (SDK v2) in the same test signs with `us-east-2`. With `s3.region=unused-region`, 21/21 fail on `us-east-2`. With the default, the fixture can't even create its bucket.
- **Apache Flink** `flink-s3-fs-base` `SeaweedFsTestContainerTest` and the hadoop/presto HA ITCases: the fixture client signs with `unused-region` (6/6 errors).
- With a scratch gateway that skips the check, Paimon `S3FileIOTest` passes 20/21 (the one failure is STS, a separate issue) and Iceberg `TestS3RestSigner` passes 7/7.

## Proposed fix

- Add a config option, for example `s3.region=*` (or `s3.region.strict=false`). When it's set, accept any credential-scope region, and still verify the signature with the client's own scope region. That already happens: `SigV4.signingKey(secret, credential)` derives the key from `credential.region()`. Only the equality check needs to be gated.
- `GetBucketLocation` should keep returning the configured region (or an empty `LocationConstraint` for `us-east-1`/`*`).
- Document it in `OPERATIONS.md` (env `CANDYBOX_S3_REGION=*`). Point out that the strict default matches AWS and that `*` is meant for dev/test and S3-compatible deployments.
- Consider making `*` the default in `compat/downstream/allinone` and in the docker-compose demo stack.

## Tests / acceptance

- Authenticator tests: with `*`, header-auth, presigned, and chunked (`STREAMING-AWS4-HMAC-SHA256-PAYLOAD`, which uses the scope in chunk signatures) requests signed for `eu-west-1` verify, and a wrong secret still fails. With the default, the current behavior is unchanged.
- Downstream: Iceberg `./gradlew :iceberg-aws:integrationTest --tests "*TestS3RestSigner"` passes 7/7; Paimon `mvn -pl paimon-filesystems/paimon-s3-impl verify` passes `S3FileIOTest` except `testSessionTokenAuth`, and the Flink `flink-s3-fs-base` `SeaweedFsTestContainerTest` passes.
