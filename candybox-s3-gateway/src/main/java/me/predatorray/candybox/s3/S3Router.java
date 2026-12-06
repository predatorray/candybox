/*
 * Copyright (c) 2026 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package me.predatorray.candybox.s3;

import java.util.HashSet;
import java.util.Locale;
import java.util.Set;

/**
 * Pure routing: classifies a request from its method, the parsed {@code bucket}/{@code key}, and the
 * set of query-parameter names into an {@link S3Action}. Path-style addressing only (the bucket is the
 * first path segment; the {@code Host} header is irrelevant). PUT-vs-copy is decided later from the
 * {@code x-amz-copy-source} header, so both classify as {@link S3Action#PUT_OBJECT} here.
 *
 * <p>Kept free of Netty types so it can be unit-tested directly. See {@code S3_GATEWAY_PLAN.md} §5.
 */
final class S3Router {

    enum S3Action {
        LIST_BUCKETS,
        CREATE_BUCKET,
        DELETE_BUCKET,
        HEAD_BUCKET,
        LIST_OBJECTS,
        LIST_OBJECT_VERSIONS,
        DELETE_OBJECTS,
        GET_BUCKET_LOCATION,
        GET_BUCKET_VERSIONING,
        GET_BUCKET_ACL,
        PUT_BUCKET_ACL,
        GET_OBJECT_ACL,
        PUT_OBJECT_ACL,
        GET_OBJECT_TAGGING,
        PUT_OBJECT_TAGGING,
        DELETE_OBJECT_TAGGING,
        LIST_MULTIPART_UPLOADS,
        PUT_OBJECT,
        GET_OBJECT,
        HEAD_OBJECT,
        DELETE_OBJECT,
        CREATE_MULTIPART_UPLOAD,
        UPLOAD_PART,
        COMPLETE_MULTIPART_UPLOAD,
        ABORT_MULTIPART_UPLOAD,
        LIST_PARTS,
        UNSUPPORTED
    }

    /**
     * Every S3 subresource / action query name from the AWS API reference, lower-cased. A request
     * carrying one of these selects a distinct API (PutObjectTagging, DeleteBucketPolicy, ...), so
     * it must be routed only to an action that implements exactly that API; any combination the
     * router does not map is {@link S3Action#UNSUPPORTED}, never the plain data operation. Ordinary
     * parameters ({@code list-type}, {@code prefix}, {@code response-*}, presign {@code X-Amz-*}, ...)
     * are not in this set and do not affect routing.
     */
    static final Set<String> SUBRESOURCES = Set.of(
            "accelerate", "acl", "analytics", "attributes", "cors", "delete", "encryption",
            "intelligent-tiering", "inventory", "legal-hold", "lifecycle", "location", "logging",
            "metrics", "notification", "object-lock", "ownershipcontrols", "partnumber", "policy",
            "policystatus", "publicaccessblock", "replication", "requestpayment", "restore",
            "retention", "select", "select-type", "tagging", "torrent", "uploadid", "uploads",
            "versionid", "versioning", "versions", "website",
            // Newer APIs, listed so they also fail closed rather than reach the base operation.
            "abac", "metadataconfiguration", "metadatainventorytable", "metadatajournaltable",
            "metadatatable", "renameobject", "session");

    private static final Set<String> NONE = Set.of();
    private static final Set<String> ACL = Set.of("acl");
    private static final Set<String> TAGGING = Set.of("tagging");
    private static final Set<String> UPLOADS = Set.of("uploads");
    private static final Set<String> UPLOAD_ID = Set.of("uploadid");
    private static final Set<String> PART = Set.of("partnumber", "uploadid");

    private S3Router() {
    }

    /**
     * @param method  the HTTP method name (upper-case: GET/PUT/HEAD/DELETE/POST)
     * @param bucket  the parsed bucket, or {@code null} for the service root ("/")
     * @param key     the parsed object key, or {@code null} if the request targets a bucket
     * @param queries the set of query-parameter names present (lower-cased)
     */
    static S3Action route(String method, String bucket, String key, Set<String> queries) {
        Set<String> sub = subresources(queries);
        if (bucket == null) {
            return "GET".equals(method) && sub.isEmpty() ? S3Action.LIST_BUCKETS : S3Action.UNSUPPORTED;
        }
        if (key == null || key.isEmpty()) {
            return routeBucket(method, sub);
        }
        // Each case matches the exact subresource set; anything else (e.g. ?retention, ?tagging&versionId,
        // ?versionId, GET ?partNumber without uploadId) is UNSUPPORTED rather than the base op.
        return switch (method) {
            case "PUT" -> sub.equals(NONE) ? S3Action.PUT_OBJECT // copy decided from x-amz-copy-source
                    : sub.equals(PART) ? S3Action.UPLOAD_PART
                    : sub.equals(ACL) ? S3Action.PUT_OBJECT_ACL
                    : sub.equals(TAGGING) ? S3Action.PUT_OBJECT_TAGGING
                    : S3Action.UNSUPPORTED;
            case "GET" -> sub.equals(NONE) ? S3Action.GET_OBJECT
                    : sub.equals(UPLOAD_ID) ? S3Action.LIST_PARTS
                    : sub.equals(ACL) ? S3Action.GET_OBJECT_ACL
                    : sub.equals(TAGGING) ? S3Action.GET_OBJECT_TAGGING
                    : S3Action.UNSUPPORTED;
            case "HEAD" -> sub.equals(NONE) ? S3Action.HEAD_OBJECT : S3Action.UNSUPPORTED;
            case "DELETE" -> sub.equals(NONE) ? S3Action.DELETE_OBJECT
                    : sub.equals(UPLOAD_ID) ? S3Action.ABORT_MULTIPART_UPLOAD
                    : sub.equals(TAGGING) ? S3Action.DELETE_OBJECT_TAGGING
                    : S3Action.UNSUPPORTED;
            case "POST" -> sub.equals(UPLOADS) ? S3Action.CREATE_MULTIPART_UPLOAD
                    : sub.equals(UPLOAD_ID) ? S3Action.COMPLETE_MULTIPART_UPLOAD
                    : S3Action.UNSUPPORTED;
            default -> S3Action.UNSUPPORTED;
        };
    }

    // Recognize object-only multipart subresources even without a key so the handler can return
    // Missing object key, rather than performing an unrelated bucket operation.
    private static S3Action routeBucket(String method, Set<String> sub) {
        return switch (method) {
            case "PUT" -> sub.equals(NONE) ? S3Action.CREATE_BUCKET
                    : sub.equals(PART) ? S3Action.UPLOAD_PART
                    : sub.equals(ACL) ? S3Action.PUT_BUCKET_ACL
                    : S3Action.UNSUPPORTED;
            case "DELETE" -> sub.equals(NONE) ? S3Action.DELETE_BUCKET
                    : sub.equals(UPLOAD_ID) ? S3Action.ABORT_MULTIPART_UPLOAD
                    : S3Action.UNSUPPORTED;
            case "HEAD" -> sub.equals(NONE) ? S3Action.HEAD_BUCKET : S3Action.UNSUPPORTED;
            case "POST" -> sub.equals(Set.of("delete")) ? S3Action.DELETE_OBJECTS
                    : sub.equals(UPLOADS) ? S3Action.CREATE_MULTIPART_UPLOAD
                    : sub.equals(UPLOAD_ID) ? S3Action.COMPLETE_MULTIPART_UPLOAD
                    : S3Action.UNSUPPORTED;
            case "GET" -> {
                if (sub.isEmpty()) {
                    yield S3Action.LIST_OBJECTS;
                }
                if (sub.size() != 1) {
                    yield S3Action.UNSUPPORTED;
                }
                // Explicit routes only; GET ?location / ?versioning / ?versions are canned stubs.
                yield switch (sub.iterator().next()) {
                    case "location" -> S3Action.GET_BUCKET_LOCATION;
                    case "versioning" -> S3Action.GET_BUCKET_VERSIONING;
                    case "acl" -> S3Action.GET_BUCKET_ACL;
                    case "versions" -> S3Action.LIST_OBJECT_VERSIONS;
                    case "uploads" -> S3Action.LIST_MULTIPART_UPLOADS;
                    case "uploadid" -> S3Action.LIST_PARTS;
                    default -> S3Action.UNSUPPORTED;
                };
            }
            default -> S3Action.UNSUPPORTED;
        };
    }

    private static Set<String> subresources(Set<String> queries) {
        Set<String> sub = new HashSet<>();
        for (String q : queries) {
            String name = q.toLowerCase(Locale.ROOT);
            if (SUBRESOURCES.contains(name)) {
                sub.add(name);
            }
        }
        return sub;
    }
}
