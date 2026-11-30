[s3] Temporary credentials: session tokens (X-Amz-Security-Token) and an STS AssumeRole endpoint

## Problem

The gateway only knows static access keys from the credentials file (`s3.key.<id>.secret/principal`). It has no notion of temporary credentials:
- No STS endpoint: `POST /` with `Action=AssumeRole&Version=2011-06-15` (or `AssumeRoleWithWebIdentity`, `GetSessionToken`) returns 400. MinIO serves STS on the same port as S3.
- No validation of `X-Amz-Security-Token` / `x-amz-security-token` (header or presigned query). Requests signed with session credentials fail because the temporary access key is unknown.

Failing downstream test: **Apache Paimon** `paimon-s3-impl` `S3FileIOTest.testSessionTokenAuth`. The MinIO fixture (`MinioTestContainer.getS3ConfigOptionsWithSessionToken`) calls STS `AssumeRole` on the S3 endpoint, then configures Hadoop S3A's `TemporaryAWSCredentialsProvider` with the returned key, secret, and session token. It fails with `AWSSecurityTokenServiceException: 400 Bad Request`. Many other projects test the temporary-credentials path the same way (Trino, Spark, and Iceberg with the REST-catalog vended credentials flow).

## Proposed fix

- Add an STS handler to the gateway: a `POST /` form body with `Action=AssumeRole` (and optionally `GetSessionToken`), SigV4-signed with service `sts`. The gateway currently requires scope service `s3` (`S3Authenticator` line ~205), so allow `sts` for this route only. It issues an access key, secret, session token, and expiration (`DurationSeconds`, 900–43200), and responds with the AWS XML shape `AssumeRoleResponse/AssumeRoleResult/Credentials{AccessKeyId,SecretAccessKey,SessionToken,Expiration}`.
- Temporary credentials map to the caller's principal, or to a role principal if role mappings are configured. Store them so that **every gateway replica** can verify them: ZooKeeper with a TTL, or a stateless self-contained token, for example an HMAC- or AEAD-sealed token embedding the secret, principal, and expiry under a cluster key, which needs no shared state. Rejections: unknown or expired token → 403 `InvalidToken` / `ExpiredToken`.
- SigV4 verification: if `x-amz-security-token` is present, resolve the temporary key and require that the token matches.
- Policies (the `Policy` param) can be ignored at first, or intersected with ACLs later.

## Tests / acceptance

- Authenticator tests: a valid session credential verifies, while a mismatched token, an expired token, and an unknown key are rejected. Presigned URLs carry `X-Amz-Security-Token`.
- STS handler tests (XML shape, duration bounds, service-scope check).
- Downstream: Paimon `S3FileIOTest#testSessionTokenAuth`. It currently also needs the any-region option from the region issue, because the fixture signs with `unused-region`.
- Document it in `OPERATIONS.md`, the auth section of `DESIGN.md`, and `compat/s3-tests/README.md`.
