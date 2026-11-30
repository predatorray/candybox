[s3] Unsupported subresources fall through to the base operation: PUT ?tagging overwrites objects, DELETE ?policy deletes buckets

**Severity: critical (silent data loss).**

## Problem

`S3Router.route` (`candybox-s3-gateway/src/main/java/me/predatorray/candybox/s3/S3Router.java`) only recognizes the query names `acl`, `uploads`, `uploadId`, `partNumber`, `delete`, `location`, `versioning`, and `versions`. Any other subresource is routed to the plain operation for that method: PUT_OBJECT, GET_OBJECT, DELETE_OBJECT, CREATE_BUCKET, LIST_OBJECTS, or DELETE_BUCKET. Standard clients use subresources Candybox doesn't implement, and today those requests destroy data instead of failing:

| Request (signed, owner credentials) | Observed | Expected |
|---|---|---|
| `PUT /b/k?tagging` (PutObjectTagging) | 200; **object body replaced by the `<Tagging>` XML** | 501 NotImplemented (or real support) |
| `PUT /b/k?retention`, `PUT /b/k?legal-hold` | 200; **object body replaced by the XML** | 501 |
| `DELETE /b/k?tagging` (DeleteObjectTagging) | 204; **object deleted** | 501 |
| `DELETE /b?policy` (DeleteBucketPolicy) | 204; **bucket deleted** | 501 (or 204 no-op only if policy is modelled) |
| `GET /b/k?tagging` | 200 with the object bytes | 501, or a `<Tagging>` document |
| `GET /b?policy` | 200 with a `ListBucketResult` | 501 / `NoSuchBucketPolicy` |
| `PUT /b?versioning`, `?lifecycle`, `?policy`, `?cors`, ... | 409 BucketAlreadyOwnedByYou (treated as CreateBucket) | 501 |
| `DELETE /b/k?versionId=X`, `GET /b/k?versionId=X` | operates on the live object, ignoring the version | 501 unless versioning is implemented (AWS returns 400 InvalidArgument for a bad version id on an unversioned bucket) |

Repro (boto3, against a running gateway):

```python
s3.put_object(Bucket='b', Key='victim', Body=b'original')
s3.put_object_tagging(Bucket='b', Key='victim', Tagging={'TagSet': [{'Key': 'a', 'Value': 'b'}]})
s3.get_object(Bucket='b', Key='victim')['Body'].read()   # -> b'<Tagging xmlns=...'
s3.delete_object_tagging(Bucket='b', Key='victim')       # object is now gone
s3.create_bucket(Bucket='x'); s3.delete_bucket_policy(Bucket='x')  # bucket is now gone
```

Downstream impact: the Apache Arrow `object_store` integration test `tagging` writes tags and then reads them back. It gets the object bytes and fails to parse them as `<Tagging>`, and the object has already been overwritten.

## Proposed fix

1. In `S3Router`, keep an explicit set of S3 subresource / action query names. Use the full list from the AWS API reference: `accelerate, acl, analytics, attributes, cors, delete, encryption, intelligent-tiering, inventory, legal-hold, lifecycle, location, logging, metrics, notification, object-lock, ownershipControls, policy, policyStatus, publicAccessBlock, replication, requestPayment, restore, retention, select, select-type, tagging, torrent, uploadId, uploads, versionId, versioning, versions, website, partNumber`. Matching is case-insensitive, because the router already lower-cases. Normal parameters like `list-type`, `prefix`, `delimiter`, `max-keys`, `continuation-token`, `start-after`, `encoding-type`, `marker`, `fetch-owner`, `response-*`, and `X-Amz-*` presign params must keep working.
2. Any request carrying a subresource that the router doesn't map to an implemented action must route to `UNSUPPORTED`. That already yields 501 `NotImplemented` (`S3Handler` `case UNSUPPORTED`). Never fall back to the base data operation. `versionId` should route to UNSUPPORTED (or 400 InvalidArgument) until versioning exists. `partNumber` without `uploadId` on GET/HEAD is "get part N", also UNSUPPORTED for now.
3. Review the "compatibility stubs" mentioned in `compat/s3-tests/README.md`. GET `?location` / `?versioning` / `?versions` are fine as explicit stubs. Each stub must be an explicit route, never the fall-through.

## Tests / acceptance

- Unit tests in `S3RouterTest` (or equivalent) for every subresource × method: an unknown subresource yields `UNSUPPORTED`, and the known ones keep their mapping.
- Gateway handler tests (in-memory fakes): after `PUT ?tagging`, `PUT ?retention`, and `DELETE ?tagging` on an object, and after `DELETE ?policy` on a bucket, the original object or bucket is unchanged and the response is 501 `NotImplemented` with a proper XML error body.
- Run `compat/s3-tests/run.sh`. Some allowlisted ceph/s3-tests may currently pass only because of this fall-through (for example tagging or Object Lock tests that "succeed"). If a test drops out, recalibrate and explain each removal in the PR, as the README's allowlist rules require. This is a correctness fix, not a regression to hide.
- Update `compat/s3-tests/README.md` (the "compatibility stubs" sentence) and `DESIGN.md` if it lists the routed actions.
