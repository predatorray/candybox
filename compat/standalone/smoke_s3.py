#!/usr/bin/env python3
"""Dependency-free SigV4 S3 smoke checks for the standalone image (Python 3 standard library only).

    smoke_s3.py ENDPOINT ACCESS_KEY SECRET_KEY INITIAL_BUCKET
"""
import datetime
import hashlib
import hmac
import sys
import urllib.error
import urllib.parse
import urllib.request

REGION = "us-east-1"


def _hmac(key, msg):
    return hmac.new(key, msg.encode("utf-8"), hashlib.sha256).digest()


def request(endpoint, access_key, secret_key, method, path, body=b"", region=REGION):
    """Sends one SigV4 (header-signed) request; returns (status, body bytes)."""
    url = urllib.parse.urlsplit(endpoint)
    now = datetime.datetime.now(datetime.timezone.utc)
    amz_date = now.strftime("%Y%m%dT%H%M%SZ")
    day = now.strftime("%Y%m%d")
    payload_hash = hashlib.sha256(body).hexdigest()
    headers = {"host": url.netloc, "x-amz-content-sha256": payload_hash, "x-amz-date": amz_date}
    signed = ";".join(sorted(headers))
    canonical = "\n".join([
        method,
        urllib.parse.quote(path, safe="/-_.~"),
        "",
        "".join(f"{k}:{headers[k]}\n" for k in sorted(headers)),
        signed,
        payload_hash,
    ])
    scope = f"{day}/{region}/s3/aws4_request"
    to_sign = "\n".join(["AWS4-HMAC-SHA256", amz_date, scope,
                         hashlib.sha256(canonical.encode("utf-8")).hexdigest()])
    key = _hmac(_hmac(_hmac(_hmac(("AWS4" + secret_key).encode("utf-8"), day), region), "s3"),
                "aws4_request")
    signature = hmac.new(key, to_sign.encode("utf-8"), hashlib.sha256).hexdigest()
    headers["authorization"] = (f"AWS4-HMAC-SHA256 Credential={access_key}/{scope}, "
                                f"SignedHeaders={signed}, Signature={signature}")
    req = urllib.request.Request(endpoint + path, data=body if method == "PUT" else None,
                                 method=method, headers=headers)
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            return resp.status, resp.read()
    except urllib.error.HTTPError as e:
        return e.code, e.read()


def check(label, condition, detail=""):
    if not condition:
        sys.exit(f"FAIL: {label} {detail}")
    print(f"ok: {label}")


def main():
    endpoint, access_key, secret_key, initial_bucket = sys.argv[1:5]
    s3 = lambda method, path, body=b"": request(endpoint, access_key, secret_key, method, path, body)

    status, body = s3("GET", "/")
    check("ListBuckets shows the initial bucket", status == 200 and
          f"<Name>{initial_bucket}</Name>".encode() in body, f"({status}) {body[:300]!r}")

    status, body = s3("PUT", f"/{initial_bucket}/seed.txt", b"seeded")
    check("PUT into the initial bucket", status == 200, f"({status}) {body[:300]!r}")

    status, body = s3("PUT", "/smoke-bucket")
    check("CreateBucket", status == 200, f"({status}) {body[:300]!r}")

    payload = b"hello from the standalone image\n" * 1000
    status, body = s3("PUT", "/smoke-bucket/dir/hello.txt", payload)
    check("PutObject", status == 200, f"({status}) {body[:300]!r}")

    status, body = s3("GET", "/smoke-bucket/dir/hello.txt")
    check("GetObject round-trips the bytes", status == 200 and body == payload, f"({status})")

    status, body = request(endpoint, access_key, secret_key, "GET", "/", region="ap-south-1")
    check("a request signed for another region is accepted (any-region)", status == 200,
          f"({status}) {body[:300]!r}")

    status, _ = request(endpoint, access_key, "wrong-secret", "GET", "/")
    check("a wrong secret is rejected with 403", status == 403, f"({status})")


if __name__ == "__main__":
    main()
