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

import static org.assertj.core.api.Assertions.assertThat;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Stream;
import me.predatorray.candybox.s3.S3Router.S3Action;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;

class S3RouterUnsupportedTest {
    @ParameterizedTest
    @CsvSource({"POST, photos, key", "POST, photos,", "PATCH, photos, key",
        "BREW, photos, key", "BREW,,"})
    void unsupportedMethodsAndPlainPosts(String method, String bucket, String key) {
        assertThat(S3Router.route(method, bucket, key, Set.of()))
                .isEqualTo(S3Router.S3Action.UNSUPPORTED);
    }

    @ParameterizedTest
    @CsvSource({
        "PUT, partnumber:uploadid, UPLOAD_PART", "POST, uploadid, COMPLETE_MULTIPART_UPLOAD",
        "POST, uploads, CREATE_MULTIPART_UPLOAD", "GET, uploadid, LIST_PARTS",
        "DELETE, uploadid, ABORT_MULTIPART_UPLOAD"
    })
    void missingKeyMultipartQueriesSelectObjectActions(String method, String queries,
                                                       S3Router.S3Action expected) {
        Set<String> names = Set.of(queries.split(":"));
        assertThat(S3Router.route(method, "photos", null, names)).isEqualTo(expected);
        assertThat(S3Router.route(method, "photos", "", names)).isEqualTo(expected);
    }

    @ParameterizedTest
    @CsvSource({
        "PUT, acl, PUT_BUCKET_ACL", "POST, delete, DELETE_OBJECTS",
        "GET, uploads, LIST_MULTIPART_UPLOADS", "GET, acl, GET_BUCKET_ACL",
        "GET, location, GET_BUCKET_LOCATION", "GET, versioning, GET_BUCKET_VERSIONING",
        "GET, versions, LIST_OBJECT_VERSIONS"
    })
    void bucketSubresourcesKeepTheirActions(String method, String query, S3Router.S3Action expected) {
        assertThat(S3Router.route(method, "photos", null, Set.of(query))).isEqualTo(expected);
        assertThat(S3Router.route(method, "photos", "", Set.of(query))).isEqualTo(expected);
    }

    /** The AWS API reference's subresource / action query names (spelled as AWS documents them). */
    private static final List<String> AWS_SUBRESOURCES = List.of("accelerate", "acl", "analytics",
            "attributes", "cors", "delete", "encryption", "intelligent-tiering", "inventory",
            "legal-hold", "lifecycle", "location", "logging", "metrics", "notification",
            "object-lock", "ownershipControls", "policy", "policyStatus", "publicAccessBlock",
            "replication", "requestPayment", "restore", "retention", "select", "select-type",
            "tagging", "torrent", "uploadId", "uploads", "versionId", "versioning", "versions",
            "website", "partNumber");

    /** Newer APIs that must also be recognized so they fail closed. */
    private static final List<String> NEWER_SUBRESOURCES = List.of("abac", "metadataConfiguration",
            "metadataInventoryTable", "metadataJournalTable", "metadataTable", "renameObject",
            "session");

    private static final List<String> METHODS = List.of("GET", "PUT", "HEAD", "DELETE", "POST");

    /** Single-subresource requests that map to an implemented action; everything else is 501. */
    private static final Map<String, S3Action> BUCKET_ROUTES = Map.of(
            "PUT acl", S3Action.PUT_BUCKET_ACL, "POST delete", S3Action.DELETE_OBJECTS,
            "GET location", S3Action.GET_BUCKET_LOCATION,
            "GET versioning", S3Action.GET_BUCKET_VERSIONING, "GET acl", S3Action.GET_BUCKET_ACL,
            "GET versions", S3Action.LIST_OBJECT_VERSIONS,
            "GET uploads", S3Action.LIST_MULTIPART_UPLOADS, "POST uploads",
            S3Action.CREATE_MULTIPART_UPLOAD, "GET uploadid", S3Action.LIST_PARTS,
            "DELETE uploadid", S3Action.ABORT_MULTIPART_UPLOAD);
    private static final Map<String, S3Action> BUCKET_ROUTES_2 = Map.of(
            "POST uploadid", S3Action.COMPLETE_MULTIPART_UPLOAD);
    private static final Map<String, S3Action> OBJECT_ROUTES = Map.of(
            "PUT acl", S3Action.PUT_OBJECT_ACL, "GET acl", S3Action.GET_OBJECT_ACL,
            "GET uploadid", S3Action.LIST_PARTS, "DELETE uploadid", S3Action.ABORT_MULTIPART_UPLOAD,
            "POST uploads", S3Action.CREATE_MULTIPART_UPLOAD,
            "POST uploadid", S3Action.COMPLETE_MULTIPART_UPLOAD,
            "GET tagging", S3Action.GET_OBJECT_TAGGING, "PUT tagging", S3Action.PUT_OBJECT_TAGGING,
            "DELETE tagging", S3Action.DELETE_OBJECT_TAGGING);

    static Stream<Arguments> everySubresourceAndMethod() {
        List<Arguments> args = new ArrayList<>();
        for (String sub : Stream.concat(AWS_SUBRESOURCES.stream(), NEWER_SUBRESOURCES.stream())
                .toList()) {
            for (String method : METHODS) {
                String k = method + " " + sub.toLowerCase(java.util.Locale.ROOT);
                S3Action bucket = BUCKET_ROUTES.getOrDefault(k,
                        BUCKET_ROUTES_2.getOrDefault(k, S3Action.UNSUPPORTED));
                args.add(Arguments.of(method, sub, bucket, OBJECT_ROUTES.getOrDefault(k,
                        S3Action.UNSUPPORTED)));
            }
        }
        return args.stream();
    }

    @ParameterizedTest(name = "{0} ?{1}")
    @MethodSource("everySubresourceAndMethod")
    void everySubresourceRoutesExplicitlyOrIsUnsupported(String method, String sub,
                                                         S3Action bucketAction, S3Action objectAction) {
        // The handler lower-cases names; the router is case-insensitive either way.
        for (Set<String> names : List.of(Set.of(sub.toLowerCase(java.util.Locale.ROOT)), Set.of(sub))) {
            assertThat(S3Router.route(method, "photos", null, names)).isEqualTo(bucketAction);
            assertThat(S3Router.route(method, "photos", "cat.jpg", names)).isEqualTo(objectAction);
            assertThat(S3Router.route(method, null, null, names)).isEqualTo(S3Action.UNSUPPORTED);
        }
    }

    @Test
    void routerSubresourceSetCoversTheAwsReference() {
        assertThat(S3Router.SUBRESOURCES).containsExactlyInAnyOrderElementsOf(
                Stream.concat(AWS_SUBRESOURCES.stream(), NEWER_SUBRESOURCES.stream())
                        .map(n -> n.toLowerCase(java.util.Locale.ROOT)).toList());
    }

    @Test
    void uploadPartRequiresExactlyPartNumberAndUploadId() {
        assertThat(S3Router.route("PUT", "photos", "k", Set.of("partnumber", "uploadid")))
                .isEqualTo(S3Action.UPLOAD_PART);
        assertThat(S3Router.route("PUT", "photos", null, Set.of("partnumber", "uploadid")))
                .isEqualTo(S3Action.UPLOAD_PART);
        assertThat(S3Router.route("PUT", "photos", "k", Set.of("partnumber", "uploadid", "tagging")))
                .isEqualTo(S3Action.UNSUPPORTED);
        assertThat(S3Router.route("GET", "photos", "k", Set.of("partnumber", "uploadid")))
                .isEqualTo(S3Action.UNSUPPORTED);
    }

    @Test
    void objectTaggingRoutesOnlyTheExactSubresource() {
        // Bucket tagging stays unsupported, and tagging combined with another subresource (a
        // versioned tagging request) never reaches the current version's tags.
        assertThat(S3Router.route("PUT", "photos", null, Set.of("tagging")))
                .isEqualTo(S3Action.UNSUPPORTED);
        assertThat(S3Router.route("GET", "photos", "k", Set.of("tagging", "versionid")))
                .isEqualTo(S3Action.UNSUPPORTED);
        assertThat(S3Router.route("DELETE", "photos", "k", Set.of("tagging", "versionid")))
                .isEqualTo(S3Action.UNSUPPORTED);
        assertThat(S3Router.route("HEAD", "photos", "k", Set.of("tagging")))
                .isEqualTo(S3Action.UNSUPPORTED);
        assertThat(S3Router.route("POST", "photos", "k", Set.of("tagging")))
                .isEqualTo(S3Action.UNSUPPORTED);
    }

    @ParameterizedTest
    @CsvSource({"PUT, acl:versionid", "GET, acl:versionid", "DELETE, uploadid:versionid",
        "GET, location:policy", "POST, delete:uploads", "GET, versions:versioning",
        "HEAD, versionid", "HEAD, partnumber", "HEAD, acl"})
    void combinationsWithAnUnmappedSubresourceAreUnsupported(String method, String queries) {
        Set<String> names = Set.of(queries.split(":"));
        assertThat(S3Router.route(method, "photos", "k", names)).isEqualTo(S3Action.UNSUPPORTED);
        assertThat(S3Router.route(method, "photos", null, names)).isEqualTo(S3Action.UNSUPPORTED);
    }

    @Test
    void ordinaryParametersDoNotChangeTheRoute() {
        Set<String> listing = Set.of("list-type", "prefix", "delimiter", "max-keys",
                "continuation-token", "start-after", "encoding-type", "marker", "fetch-owner",
                "x-id");
        assertThat(S3Router.route("GET", "photos", null, listing)).isEqualTo(S3Action.LIST_OBJECTS);
        Set<String> presigned = Set.of("x-amz-algorithm", "x-amz-credential", "x-amz-date",
                "x-amz-expires", "x-amz-signedheaders", "x-amz-signature", "response-content-type",
                "response-content-disposition");
        assertThat(S3Router.route("GET", "photos", "k", presigned)).isEqualTo(S3Action.GET_OBJECT);
        assertThat(S3Router.route("PUT", "photos", "k", presigned)).isEqualTo(S3Action.PUT_OBJECT);
        assertThat(S3Router.route("DELETE", "photos", "k", presigned)).isEqualTo(S3Action.DELETE_OBJECT);
        assertThat(S3Router.route("GET", null, null, presigned)).isEqualTo(S3Action.LIST_BUCKETS);
        assertThat(S3Router.route("GET", "photos", null, Set.of("versions", "key-marker",
                "version-id-marker", "prefix"))).isEqualTo(S3Action.LIST_OBJECT_VERSIONS);
        assertThat(S3Router.route("GET", "photos", null, Set.of("uploads", "upload-id-marker",
                "key-marker", "max-uploads"))).isEqualTo(S3Action.LIST_MULTIPART_UPLOADS);
        assertThat(S3Router.route("GET", "photos", "k", Set.of("uploadid", "part-number-marker",
                "max-parts"))).isEqualTo(S3Action.LIST_PARTS);
    }
}
