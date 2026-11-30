[s3] GET ?location / ?versioning return 200 for ~5 s after DeleteBucket (stale ACL cache), breaking s3fs bucket re-creation

## Problem

After `DELETE /b` succeeds, `HEAD /b` and listing correctly return 404. But `GET /b?location` and `GET /b?versioning` keep returning **200** for about 5 seconds. A bucket that never existed returns NoSuchBucket correctly.

Root cause:
- `S3Handler` answers `GET_BUCKET_LOCATION` / `GET_BUCKET_VERSIONING` with static XML and doesn't check that the bucket exists.
- The only existence check on that path is the authorization lookup in `S3AccessControl`, which reads the Box ACL through a `TtlCache` (`CACHE_TTL_MILLIS = 5_000`).
- `DELETE_BUCKET` (`store.deleteBox(...)`) doesn't call `S3AccessControl`'s `cache.invalidate(box)`, so the deleted Box's ACL stays cached.

Downstream impact: **pyarrow** tests wrap `s3fs` in `PyFileSystem(FSSpecHandler(s3fs.S3FileSystem(...)))`. The fixture creates bucket `pyarrow-filesystem` for each test and deletes it in teardown. s3fs `mkdir` probes `GET ?location` to decide whether the bucket exists, sees the stale 200, and skips CreateBucket. The test then fails with `NoSuchBucket`: 32 errors and 2 failures in `pyarrow/tests/test_fs.py`, while every s3fs test passes when run alone.

Repro:

```python
s3.create_bucket(Bucket='stale'); s3.delete_bucket(Bucket='stale')
s3.get_bucket_location(Bucket='stale')   # 200, expected NoSuchBucket
```

## Proposed fix

- Call `accessControl.invalidate(bucket)` after a successful DeleteBucket. Also do it after CreateBucket, so a re-created bucket doesn't inherit a stale ACL, and after PutBucketAcl if that isn't done already.
- Make `GET ?location`, `?versioning`, `?versions`, and the other bucket-level stubs check existence explicitly (`store.headBox`) and return `NoSuchBucket`, instead of relying on the ACL lookup.
- Gateways are stateless and can run as several replicas, and a delete through gateway A leaves gateway B's cache stale for up to 5 s. Document that bound (DESIGN.md / OPERATIONS.md) or invalidate through a ZK watch. A per-gateway invalidation plus an explicit existence check on these routes is the minimum.

## Tests / acceptance

- Handler tests with the fakes: create, delete, then immediately `?location` and `?versioning` give 404 NoSuchBucket. Create, delete, then re-create gives 200 with the new owner's ACL.
- Downstream: `pytest --enable-s3 pyarrow/tests/test_fs.py -k s3fs` (with the Candybox `s3_server` fixture from the parent issue) passes.
