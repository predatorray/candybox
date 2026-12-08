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
package me.predatorray.candybox.server;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import me.predatorray.candybox.common.Partitioning;
import me.predatorray.candybox.bookkeeper.fake.InMemoryLedgerStore;
import me.predatorray.candybox.common.BoxName;
import me.predatorray.candybox.common.CandyKey;
import me.predatorray.candybox.common.CandyPrecondition;
import me.predatorray.candybox.common.ObjectHeaders;
import me.predatorray.candybox.common.ObjectTags;
import me.predatorray.candybox.common.auth.Principal;
import me.predatorray.candybox.common.auth.StandardAuthorizer;
import me.predatorray.candybox.common.exception.CandyboxException;
import me.predatorray.candybox.common.exception.AccessDeniedException;
import me.predatorray.candybox.common.exception.AuthenticationException;
import me.predatorray.candybox.common.exception.BoxAlreadyExistsException;
import me.predatorray.candybox.common.exception.BoxNotEmptyException;
import me.predatorray.candybox.common.exception.LimitExceededException;
import me.predatorray.candybox.common.exception.ValidationException;
import me.predatorray.candybox.common.exception.FencedException;
import me.predatorray.candybox.common.exception.SerializationException;
import me.predatorray.candybox.common.exception.StorageException;
import me.predatorray.candybox.common.ManualClock;
import me.predatorray.candybox.common.config.CandyboxConfig;
import me.predatorray.candybox.coordination.fake.InMemoryCoordinationService;
import me.predatorray.candybox.protocol.Frame;
import me.predatorray.candybox.protocol.Message;
import me.predatorray.candybox.protocol.MessageCodec;
import me.predatorray.candybox.protocol.Opcode;
import me.predatorray.candybox.protocol.transport.RequestHandler;
import me.predatorray.candybox.protocol.transport.ConnectionContext;
import org.junit.jupiter.api.Test;

/**
 * Exercises the server-side request dispatcher {@link NodeRequestHandler} directly over the protocol
 * codec, driving a real {@link CandyboxNode} backed by the in-memory {@code LedgerStore} /
 * {@code CoordinationService} fakes (no BookKeeper, ZooKeeper or sockets). Focuses on the dispatch
 * branches and error mappings that the socket-level integration tests do not deterministically reach:
 * {@code MOVED} re-routing, not-found, malformed frames, validation errors and the multipart listing
 * operations.
 */
class NodeRequestHandlerTest {

    private static final MessageCodec CODEC = new MessageCodec();

    private static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    private static Message roundTrip(RequestHandler handler, Message request) {
        Frame response = handler.handle(CODEC.encode(request));
        return CODEC.decode(response);
    }

    /** Multipart minimum dropped to 0 so small in-memory parts complete. */
    private static CandyboxConfig config() {
        return CandyboxConfig.builder().multipartMinPartBytes(0).build();
    }

    @Test
    void managedBoxesRejectAllLegacyDataPathsAndNamespaceActionsUseBoxPermissions() {
        try (var store = new InMemoryLedgerStore();
             var node = new CandyboxNode(1, config(), store,
                     new InMemoryCoordinationService(), new ManualClock(1000))) {
            var handler = node.requestHandler();
            assertThat(roundTrip(handler, new Message.CreateNamespaceBoxRequest("managed", 8)))
                    .isInstanceOf(Message.OkResponse.class);
            for (Message request : List.of(
                    new Message.PutCandyRequest("managed", "l/61", null, Map.of(), null, new byte[0]),
                    new Message.GetCandyRequest("managed", "l/61"),
                    new Message.DeleteCandyRequest("managed", "l/61"),
                    new Message.CreateMultipartUploadRequest("managed", "l/61", null, Map.of()),
                    new Message.CopyCandyRequest("managed", "l/61", "x", null),
                    new Message.RenameCandyRequest("managed", "l/61", "x", null))) {
                assertThat(roundTrip(handler, request)).isInstanceOf(Message.ErrorResponse.class);
            }
            var create = new Message.NamespaceRequest("managed", "a",
                    me.predatorray.candybox.common.namespace.NamespaceOperation.CREATE,
                    null, new byte[0], 100, 0, 2, null, 0);
            assertThat(roundTrip(handler, create)).isInstanceOf(Message.NamespaceResponse.class);
            node.authorizer(new StandardAuthorizer(List.of("Admin:ops"), b -> node.aclStore().get(b)));
            var context = new ConnectionContext(); context.authenticated(Principal.user("outsider"));
            node.aclStore().seed("managed", me.predatorray.candybox.common.auth.BoxAcl.privateTo(Principal.user("owner")));
            assertThat(CODEC.decode(handler.handle(context, CODEC.encode(create))))
                    .isInstanceOf(Message.AccessDeniedResponse.class);
        }
    }

    @Test
    void missingSyrupDetailsAreHiddenFromAnAuthenticatedBoxOwner() {
        InMemoryLedgerStore store = new InMemoryLedgerStore();
        try (CandyboxNode node = new CandyboxNode(1, config(), store,
                new InMemoryCoordinationService(), new ManualClock(1000))) {
            node.authorizer(new StandardAuthorizer(List.of("Admin:ops"),
                    box -> node.aclStore().get(box)));
            ConnectionContext context = new ConnectionContext();
            context.authenticated(Principal.user("alice"));
            RequestHandler handler = node.requestHandler();
            assertThat(node.authorizer().isSuperUser(context.principalOrAnonymous())).isFalse();
            assertThat(CODEC.decode(handler.handle(context,
                    CODEC.encode(new Message.CreateBoxRequest("private-box", 1)))))
                    .isInstanceOf(Message.OkResponse.class);
            assertThat(CODEC.decode(handler.handle(context, CODEC.encode(new Message.PutCandyRequest(
                    "private-box", "k", null, Map.of(), null, bytes("value"))))))
                    .isInstanceOf(Message.OkResponse.class);
            long syrupId = node.engine(BoxName.of("private-box"), "k")
                    .resolveLocator(CandyKey.of("k")).segments().get(0).syrupId();
            store.deleteLedger(syrupId);

            Message response = CODEC.decode(handler.handle(context,
                    CODEC.encode(new Message.GetCandyRequest("private-box", "k"))));

            assertThat(response).isInstanceOf(Message.ErrorResponse.class);
            Message.ErrorResponse error = (Message.ErrorResponse) response;
            assertThat(error.errorType()).isEqualTo("LedgerNotFoundException");
            assertThat(error.message()).doesNotContain("No such ledger: " + syrupId);
            assertInternalErrorWithReference(error);
        }
    }

    @Test
    void internalFailuresKeepTheirTypeButHideTheirDetails() {
        try (CandyboxNode node = new CandyboxNode(1, config(), new InMemoryLedgerStore(),
                new InMemoryCoordinationService(), new ManualClock(1000))) {
            List<RuntimeException> failures = List.of(
                    new StorageException("private-ledger-918273"),
                    new SerializationException("private-record-offset-918273"),
                    new FencedException("private-ledger-918273"),
                    new CandyboxException("private-backend-918273"),
                    new IllegalStateException("private-runtime-918273"));
            java.util.Set<String> references = new java.util.HashSet<>();
            for (RuntimeException failure : failures) {
                node.authorizer((principal, operation, resource) -> {
                    throw failure;
                });
                Message response = roundTrip(node.requestHandler(), new Message.ListBoxesRequest());
                assertThat(response).isInstanceOf(Message.ErrorResponse.class);
                Message.ErrorResponse error = (Message.ErrorResponse) response;
                assertThat(error.errorType()).isEqualTo(failure instanceof CandyboxException
                        ? failure.getClass().getSimpleName() : "InternalError");
                assertThat(error.message()).doesNotContain(failure.getMessage());
                assertInternalErrorWithReference(error);
                assertThat(references.add(error.message())).isTrue();
            }
        }
    }

    @Test
    void userFacingFailuresKeepTheirTypeAndMessage() {
        try (CandyboxNode node = new CandyboxNode(1, config(), new InMemoryLedgerStore(),
                new InMemoryCoordinationService(), new ManualClock(1000))) {
            List<CandyboxException> failures = List.of(
                    new ValidationException("InvalidRange: outside object bounds"),
                    new LimitExceededException("Candy exceeds configured size limit"),
                    new BoxAlreadyExistsException("existing-box"),
                    new BoxNotEmptyException("existing-box"),
                    new AuthenticationException("Authentication required"),
                    new AccessDeniedException("Read access required"));
            for (CandyboxException failure : failures) {
                node.authorizer((principal, operation, resource) -> {
                    throw failure;
                });
                Message response = roundTrip(node.requestHandler(), new Message.ListBoxesRequest());
                Message expected = failure instanceof AccessDeniedException
                        ? new Message.AccessDeniedResponse(failure.getMessage())
                        : new Message.ErrorResponse(failure.getClass().getSimpleName(),
                                failure.getMessage());
                assertThat(response).isEqualTo(expected);
            }
        }
    }

    private static void assertInternalErrorWithReference(Message.ErrorResponse error) {
        assertThat(error.message()).startsWith("Internal server error. Reference: ");
        String reference = error.message().substring("Internal server error. Reference: ".length());
        assertThat(UUID.fromString(reference).toString()).isEqualTo(reference);
    }

    @Test
    void malformedFrameMapsToProtocolError() {
        try (CandyboxNode node = new CandyboxNode(1, config(), new InMemoryLedgerStore(),
                new InMemoryCoordinationService(), new ManualClock(1000))) {
            RequestHandler handler = node.requestHandler();
            // A frame whose body the codec cannot decode (a PUT opcode with a truncated payload) must
            // come back as an ErrorResponse, not blow up the connection.
            Frame garbage = new Frame(Opcode.PUT_CANDY, new byte[] {1, 2, 3, 4});
            Message response = CODEC.decode(handler.handle(garbage));
            assertThat(response).isInstanceOf(Message.ErrorResponse.class);
            assertThat(((Message.ErrorResponse) response).errorType()).isEqualTo("ProtocolError");
        }
    }

    @Test
    void requestForUnknownBoxIsNotFound() {
        try (CandyboxNode node = new CandyboxNode(1, config(), new InMemoryLedgerStore(),
                new InMemoryCoordinationService(), new ManualClock(1000))) {
            RequestHandler handler = node.requestHandler();
            // No node owns "absent-box": a Box-routed request resolves to NotFound (no other owner).
            assertThat(roundTrip(handler, new Message.GetCandyRequest("absent-box", "k")))
                    .isInstanceOf(Message.NotFoundResponse.class);
            assertThat(roundTrip(handler, new Message.HeadBoxRequest("absent-box")))
                    .isInstanceOf(Message.NotFoundResponse.class);
        }
    }

    @Test
    void requestForBoxOwnedElsewhereIsRedirectedWithMoved() {
        // Two nodes sharing one coordination service and store: node 1 owns the Box, so a request to
        // node 2 must come back as MOVED(1) — the re-route signal the client follows.
        InMemoryLedgerStore store = new InMemoryLedgerStore();
        InMemoryCoordinationService coordination = new InMemoryCoordinationService();
        try (CandyboxNode owner = new CandyboxNode(1, config(), store, coordination, new ManualClock(1000));
             CandyboxNode other = new CandyboxNode(2, config(), store, coordination, new ManualClock(1000))) {
            owner.createBox(BoxName.of("shared-box"));

            Message response = roundTrip(other.requestHandler(),
                    new Message.GetCandyRequest("shared-box", "k"));
            assertThat(response).isInstanceOf(Message.MovedResponse.class);
            assertThat(((Message.MovedResponse) response).ownerNodeId()).isEqualTo(1);
        }
        store.close();
    }

    @Test
    void everyKeyedAndPartitionedRequestRedirectsWithMovedFromANonOwner() {
        // Node 1 owns the (single-partition) Box; every Box-routed request sent to node 2 must come
        // back as MOVED(1) — this pins the per-message routing-key/partition extraction.
        InMemoryLedgerStore store = new InMemoryLedgerStore();
        InMemoryCoordinationService coordination = new InMemoryCoordinationService();
        try (CandyboxNode owner = new CandyboxNode(1, config(), store, coordination, new ManualClock(1000));
             CandyboxNode other = new CandyboxNode(2, config(), store, coordination, new ManualClock(1000))) {
            owner.createBox(BoxName.of("routed-box"), 1);
            RequestHandler handler = other.requestHandler();

            List<Message> boxRouted = List.of(
                    new Message.PutCandyRequest("routed-box", "k", null, Map.of(), null, bytes("v")),
                    new Message.GetCandyRequest("routed-box", "k"),
                    new Message.RangeGetCandyRequest("routed-box", "k", 0, 1),
                    new Message.HeadCandyRequest("routed-box", "k"),
                    new Message.DeleteCandyRequest("routed-box", "k"),
                    new Message.CopyCandyRequest("routed-box", "k", "k2", null),
                    new Message.RenameCandyRequest("routed-box", "k", "k2", null),
                    new Message.DeleteRangeRequest("routed-box", 0, "p/", null, null),
                    new Message.ListCandiesRequest("routed-box", 0, null, null, 10),
                    new Message.CreateMultipartUploadRequest("routed-box", "k", null, Map.of()),
                    new Message.UploadPartRequest("routed-box", "k", "u1", 1, bytes("v")),
                    new Message.CompleteMultipartUploadRequest("routed-box", "k", "u1", List.of(), null),
                    new Message.AbortMultipartUploadRequest("routed-box", "k", "u1"),
                    new Message.ListMultipartUploadsRequest("routed-box", 0, null, null, null, 10),
                    new Message.ListPartsRequest("routed-box", "k", "u1", 0, 10),
                    new Message.UploadPartCopyRequest("routed-box", "k", "u1", 1, "src", -1, -1));
            for (Message request : boxRouted) {
                Message response = roundTrip(handler, request);
                assertThat(response).as(request.opcode().toString())
                        .isInstanceOf(Message.MovedResponse.class);
                assertThat(((Message.MovedResponse) response).ownerNodeId()).isEqualTo(1);
            }

            // Box-level requests are answered from coordination, not redirected.
            assertThat(roundTrip(handler, new Message.HeadBoxRequest("routed-box")))
                    .isInstanceOf(Message.OkResponse.class);
            Message info = roundTrip(handler, new Message.BoxInfoRequest("routed-box"));
            assertThat(((Message.BoxInfoResponse) info).partitionCount()).isEqualTo(1);
            assertThat(roundTrip(handler, new Message.BoxInfoRequest("ghost-box")))
                    .isInstanceOf(Message.NotFoundResponse.class);

            // A non-force deleteBox needs partitions node 1 still owns: a NotOwner error, not MOVED.
            Message denied = roundTrip(handler, new Message.DeleteBoxRequest("routed-box", false));
            assertThat(denied).isInstanceOf(Message.ErrorResponse.class);
            assertThat(((Message.ErrorResponse) denied).errorType()).isEqualTo("NotOwnerException");
        }
        store.close();
    }

    @Test
    void unownedPartitionOfAnExistingBoxIsUnavailableNotNotFound() {
        ManualClock clock = new ManualClock(1000);
        InMemoryLedgerStore store = new InMemoryLedgerStore();
        InMemoryCoordinationService coordination = new InMemoryCoordinationService(clock);
        CandyboxConfig config = CandyboxConfig.builder().leaseRenewIntervalMillis(0)
                .ownershipLeaseTtlMillis(10_000).build();
        try (CandyboxNode owner = new CandyboxNode(1, config, store, coordination, clock);
             CandyboxNode other = new CandyboxNode(2, config, store, coordination, clock)) {
            owner.createBox(BoxName.of("gap-box"), 1);
            assertThat(roundTrip(owner.requestHandler(), new Message.PutCandyRequest(
                    "gap-box", "k", null, Map.of(), null, bytes("v"))))
                    .isInstanceOf(Message.OkResponse.class);

            clock.advance(11_000); // the owner's lease lapses; no one has taken over yet

            List<Message> requests = List.of(
                    new Message.GetCandyRequest("gap-box", "k"),
                    new Message.HeadCandyRequest("gap-box", "k"),
                    new Message.PutCandyRequest("gap-box", "k", null, Map.of(), null, bytes("v2")),
                    new Message.DeleteCandyRequest("gap-box", "k"),
                    new Message.ListCandiesRequest("gap-box", 0, null, null, 10));
            // Both the lapsed owner and a node that never held the partition answer UNAVAILABLE.
            for (CandyboxNode node : List.of(owner, other)) {
                for (Message request : requests) {
                    assertThat(roundTrip(node.requestHandler(), request))
                            .as("node %d %s", node.nodeId(), request.opcode())
                            .isInstanceOf(Message.UnavailableResponse.class);
                }
            }
        }
        store.close();
    }

    @Test
    void deletedBoxWithCachedDescriptorIsStillNotFound() {
        InMemoryLedgerStore store = new InMemoryLedgerStore();
        InMemoryCoordinationService coordination = new InMemoryCoordinationService();
        try (CandyboxNode owner = new CandyboxNode(1, config(), store, coordination, new ManualClock(1000));
             CandyboxNode other = new CandyboxNode(2, config(), store, coordination, new ManualClock(1000))) {
            owner.createBox(BoxName.of("doomed-box"), 1);
            // Caches the descriptor on node 2.
            assertThat(roundTrip(other.requestHandler(), new Message.GetCandyRequest("doomed-box", "k")))
                    .isInstanceOf(Message.MovedResponse.class);

            owner.deleteBox(BoxName.of("doomed-box"), false);

            assertThat(roundTrip(other.requestHandler(), new Message.GetCandyRequest("doomed-box", "k")))
                    .isInstanceOf(Message.NotFoundResponse.class);
        }
        store.close();
    }

    @Test
    void crossPartitionServerSideCopyIsRejectedAsValidationError() {
        try (CandyboxNode node = new CandyboxNode(1, config(), new InMemoryLedgerStore(),
                new InMemoryCoordinationService(), new ManualClock(1000))) {
            RequestHandler handler = node.requestHandler();
            roundTrip(handler, new Message.CreateBoxRequest("split-box", 4));

            // Find two keys in different partitions: the zero-copy path must refuse them (the client
            // is responsible for the byte-copy fallback).
            String src = keyInPartition(0, 4);
            String dst = keyInPartition(3, 4);
            roundTrip(handler, new Message.PutCandyRequest("split-box", src, null, Map.of(), null,
                    bytes("v")));
            for (Message request : List.of(
                    new Message.CopyCandyRequest("split-box", src, dst, null),
                    new Message.RenameCandyRequest("split-box", src, dst, null),
                    new Message.UploadPartCopyRequest("split-box", dst, "u1", 1, src, -1, -1))) {
                Message response = roundTrip(handler, request);
                assertThat(response).as(request.opcode().toString())
                        .isInstanceOf(Message.ErrorResponse.class);
                assertThat(((Message.ErrorResponse) response).message())
                        .contains("Cross-partition");
            }
        }
    }

    @Test
    void copyWithMetadataReplacementUpdatesInPlaceAndAcrossPartitions() {
        try (CandyboxNode node = new CandyboxNode(1, config(), new InMemoryLedgerStore(),
                new InMemoryCoordinationService(), new ManualClock(1000))) {
            RequestHandler handler = node.requestHandler();
            roundTrip(handler, new Message.CreateBoxRequest("meta-box", 4));
            String src = keyInPartition(0, 4);
            String dst = keyInPartition(3, 4);
            roundTrip(handler, new Message.PutCandyRequest("meta-box", src, "text/plain",
                    Map.of("old", "1"), null, bytes("payload")));

            Message.HeadCandyResponse original = (Message.HeadCandyResponse) roundTrip(handler,
                    new Message.HeadCandyRequest("meta-box", src));
            assertThat(original.etag()).isNotNull();

            // A plain self-copy is still refused; a replacing one updates the metadata in place.
            assertThat(roundTrip(handler, new Message.CopyCandyRequest("meta-box", src, src, null)))
                    .isInstanceOf(Message.ErrorResponse.class);
            Message inPlace = roundTrip(handler, new Message.CopyCandyRequest("meta-box", src, src,
                    null, null, List.of(), CandyPrecondition.NONE, CandyPrecondition.NONE,
                    new Message.MetadataReplacement("text/html", Map.of("new", "2"))));
            assertThat(inPlace).isInstanceOf(Message.HeadCandyResponse.class);
            Message.HeadCandyResponse head = (Message.HeadCandyResponse) roundTrip(handler,
                    new Message.HeadCandyRequest("meta-box", src));
            assertThat(head.contentType()).isEqualTo("text/html");
            assertThat(head.userMetadata()).isEqualTo(Map.of("new", "2"));
            assertThat(head.etag()).isEqualTo(original.etag()); // same bytes, same stored ETag
            assertThat(((Message.CandyDataResponse) roundTrip(handler,
                    new Message.GetCandyRequest("meta-box", src))).data()).isEqualTo(bytes("payload"));

            // Cross-partition copy: the replacement rides on the zero-copy put.
            String relay = ((Message.CandyLocatorResponse) roundTrip(handler,
                    new Message.GetCandyLocatorRequest("meta-box", src))).relayToken();
            Message copied = roundTrip(handler, new Message.ZeroCopyPutRequest("meta-box", dst, 0,
                    relay, null, List.of(), null, CandyPrecondition.NONE,
                    new Message.MetadataReplacement("image/png", Map.of("x", "y"))));
            assertThat(copied).isInstanceOf(Message.HeadCandyResponse.class);
            head = (Message.HeadCandyResponse) roundTrip(handler,
                    new Message.HeadCandyRequest("meta-box", dst));
            assertThat(head.contentType()).isEqualTo("image/png");
            assertThat(head.userMetadata()).isEqualTo(Map.of("x", "y"));
            assertThat(head.etag()).isEqualTo(original.etag());
            assertThat(((Message.CandyDataResponse) roundTrip(handler,
                    new Message.GetCandyRequest("meta-box", dst))).data()).isEqualTo(bytes("payload"));
        }
    }

    @Test
    void objectHeadersArePutHeadCopiedAndReplacedOnEveryPath() {
        ObjectHeaders headers = new ObjectHeaders(Map.of(ObjectHeaders.CACHE_CONTROL, "no-cache",
                ObjectHeaders.CONTENT_DISPOSITION, "inline"));
        ObjectHeaders replaced = new ObjectHeaders(Map.of(ObjectHeaders.CONTENT_LANGUAGE, "fr"));
        try (CandyboxNode node = new CandyboxNode(1, config(), new InMemoryLedgerStore(),
                new InMemoryCoordinationService(), new ManualClock(1000))) {
            RequestHandler handler = node.requestHandler();
            roundTrip(handler, new Message.CreateBoxRequest("hdr-box", 4));
            String src = keyInPartition(0, 4);
            String dst = keyInPartition(3, 4);
            String other = keyInPartition(2, 4);
            roundTrip(handler, new Message.PutCandyRequest("hdr-box", src, "text/plain", Map.of(),
                    null, bytes("payload"), null, List.of(), CandyPrecondition.NONE, headers));
            assertThat(((Message.HeadCandyResponse) roundTrip(handler,
                    new Message.HeadCandyRequest("hdr-box", src))).headers()).isEqualTo(headers);

            // A plain cross-partition copy keeps the source's headers ...
            String relay = ((Message.CandyLocatorResponse) roundTrip(handler,
                    new Message.GetCandyLocatorRequest("hdr-box", src))).relayToken();
            Message.HeadCandyResponse copied = (Message.HeadCandyResponse) roundTrip(handler,
                    new Message.ZeroCopyPutRequest("hdr-box", dst, 0, relay, null, List.of(), null));
            assertThat(copied.headers()).isEqualTo(headers);
            // ... and a replacing one takes the request's.
            relay = ((Message.CandyLocatorResponse) roundTrip(handler,
                    new Message.GetCandyLocatorRequest("hdr-box", src))).relayToken();
            roundTrip(handler, new Message.ZeroCopyPutRequest("hdr-box", other, 0, relay, null,
                    List.of(), null, CandyPrecondition.NONE,
                    new Message.MetadataReplacement("text/html", Map.of(), replaced)));
            assertThat(((Message.HeadCandyResponse) roundTrip(handler,
                    new Message.HeadCandyRequest("hdr-box", other))).headers()).isEqualTo(replaced);

            // In place, a replacement without headers clears them.
            Message.HeadCandyResponse cleared = (Message.HeadCandyResponse) roundTrip(handler,
                    new Message.CopyCandyRequest("hdr-box", src, src, null, null, List.of(),
                            CandyPrecondition.NONE, CandyPrecondition.NONE,
                            new Message.MetadataReplacement("text/plain", Map.of())));
            assertThat(cleared.headers()).isEqualTo(ObjectHeaders.EMPTY);
            assertThat(((Message.HeadCandyResponse) roundTrip(handler,
                    new Message.HeadCandyRequest("hdr-box", dst))).headers()).isEqualTo(headers);

            // A multipart upload records its headers for the completed object.
            String uploadId = ((Message.CreateMultipartUploadResponse) roundTrip(handler,
                    new Message.CreateMultipartUploadRequest("hdr-box", "mp", null, Map.of(),
                            headers))).uploadId();
            Message.UploadPartResponse part = (Message.UploadPartResponse) roundTrip(handler,
                    new Message.UploadPartRequest("hdr-box", "mp", uploadId, 1, bytes("abc")));
            Message.HeadCandyResponse done = (Message.HeadCandyResponse) roundTrip(handler,
                    new Message.CompleteMultipartUploadRequest("hdr-box", "mp", uploadId,
                            List.of(new Message.CompletedPart(1, part.crc32c(), part.md5Hex())),
                            null));
            assertThat(done.headers()).isEqualTo(headers);
        }
    }

    @Test
    void objectTagsArePutRetaggedCopiedAndReplacedOnEveryPath() {
        ObjectTags tags = new ObjectTags(Map.of("project", "candy", "team", "s3"));
        ObjectTags replaced = new ObjectTags(Map.of("k", "v"));
        try (CandyboxNode node = new CandyboxNode(1, config(), new InMemoryLedgerStore(),
                new InMemoryCoordinationService(), new ManualClock(1000))) {
            RequestHandler handler = node.requestHandler();
            roundTrip(handler, new Message.CreateBoxRequest("tag-box", 4));
            String src = keyInPartition(0, 4);
            String dst = keyInPartition(3, 4);
            String other = keyInPartition(2, 4);
            roundTrip(handler, new Message.PutCandyRequest("tag-box", src, "text/plain", Map.of(),
                    null, bytes("payload"), null, List.of(), CandyPrecondition.NONE,
                    ObjectHeaders.EMPTY, tags));
            Message.HeadCandyResponse head = (Message.HeadCandyResponse) roundTrip(handler,
                    new Message.HeadCandyRequest("tag-box", src));
            assertThat(head.tags()).isEqualTo(tags);

            // A plain cross-partition copy keeps the source's tags ...
            String relay = ((Message.CandyLocatorResponse) roundTrip(handler,
                    new Message.GetCandyLocatorRequest("tag-box", src))).relayToken();
            assertThat(((Message.HeadCandyResponse) roundTrip(handler,
                    new Message.ZeroCopyPutRequest("tag-box", dst, 0, relay, null, List.of(),
                            null))).tags()).isEqualTo(tags);
            // ... and a tag-replacing one takes the request's, keeping the source's metadata.
            relay = ((Message.CandyLocatorResponse) roundTrip(handler,
                    new Message.GetCandyLocatorRequest("tag-box", src))).relayToken();
            Message.HeadCandyResponse retagged = (Message.HeadCandyResponse) roundTrip(handler,
                    new Message.ZeroCopyPutRequest("tag-box", other, 0, relay, null, List.of(),
                            null, CandyPrecondition.NONE, null, replaced));
            assertThat(retagged.tags()).isEqualTo(replaced);
            assertThat(retagged.contentType()).isEqualTo("text/plain");

            // PutObjectTagging keeps the ETag and Last-Modified; an empty set deletes the tags.
            assertThat(roundTrip(handler, new Message.SetCandyTagsRequest("tag-box", src,
                    replaced))).isInstanceOf(Message.OkResponse.class);
            Message.HeadCandyResponse after = (Message.HeadCandyResponse) roundTrip(handler,
                    new Message.HeadCandyRequest("tag-box", src));
            assertThat(after.tags()).isEqualTo(replaced);
            assertThat(after.etag()).isEqualTo(head.etag());
            assertThat(after.createdAtMillis()).isEqualTo(head.createdAtMillis());
            roundTrip(handler, new Message.SetCandyTagsRequest("tag-box", src, ObjectTags.EMPTY));
            assertThat(((Message.HeadCandyResponse) roundTrip(handler,
                    new Message.HeadCandyRequest("tag-box", src))).tags().isEmpty()).isTrue();
            // Over-limit tags and a missing object are refused by the owner.
            Message tooLong = roundTrip(handler, new Message.SetCandyTagsRequest("tag-box", src,
                    new ObjectTags(Map.of("k".repeat(129), "v"))));
            assertThat(tooLong).isInstanceOf(Message.ErrorResponse.class);
            assertThat(((Message.ErrorResponse) tooLong).errorType())
                    .isEqualTo("ValidationException");
            assertThat(roundTrip(handler, new Message.SetCandyTagsRequest("tag-box", "missing",
                    replaced))).isInstanceOf(Message.NotFoundResponse.class);

            // An in-place copy replacing the tags with none clears them.
            Message.HeadCandyResponse cleared = (Message.HeadCandyResponse) roundTrip(handler,
                    new Message.CopyCandyRequest("tag-box", dst, dst,
                            null, null, List.of(), CandyPrecondition.NONE, CandyPrecondition.NONE,
                            new Message.MetadataReplacement("text/plain", Map.of()),
                            ObjectTags.EMPTY));
            assertThat(cleared.tags().isEmpty()).isTrue();

            // A multipart upload records its tags for the completed object.
            String uploadId = ((Message.CreateMultipartUploadResponse) roundTrip(handler,
                    new Message.CreateMultipartUploadRequest("tag-box", "mp", null, Map.of(),
                            ObjectHeaders.EMPTY, tags))).uploadId();
            Message.UploadPartResponse part = (Message.UploadPartResponse) roundTrip(handler,
                    new Message.UploadPartRequest("tag-box", "mp", uploadId, 1, bytes("abc")));
            Message.HeadCandyResponse done = (Message.HeadCandyResponse) roundTrip(handler,
                    new Message.CompleteMultipartUploadRequest("tag-box", "mp", uploadId,
                            List.of(new Message.CompletedPart(1, part.crc32c(), part.md5Hex())),
                            null));
            assertThat(done.tags()).isEqualTo(tags);
        }
    }

    private static String keyInPartition(int partition, int count) {
        for (int i = 0; i < 10_000; i++) {
            String candidate = "key-" + i;
            if (Partitioning.partitionOf(candidate, count) == partition) {
                return candidate;
            }
        }
        throw new AssertionError("no key found for partition " + partition);
    }

    @Test
    void duplicateCreateBoxAndNonEmptyDeleteMapToErrorResponses() {
        try (CandyboxNode node = new CandyboxNode(1, config(), new InMemoryLedgerStore(),
                new InMemoryCoordinationService(), new ManualClock(1000))) {
            RequestHandler handler = node.requestHandler();
            assertThat(roundTrip(handler, new Message.CreateBoxRequest("dup-box", 1)))
                    .isInstanceOf(Message.OkResponse.class);
            // Re-create is a typed CandyboxException -> ErrorResponse.
            assertThat(roundTrip(handler, new Message.CreateBoxRequest("dup-box", 1)))
                    .isInstanceOf(Message.ErrorResponse.class);

            roundTrip(handler, new Message.PutCandyRequest("dup-box", "k", null, Map.of(), null,
                    bytes("v")));
            // Non-empty Box without force -> ErrorResponse (BoxNotEmpty).
            assertThat(roundTrip(handler, new Message.DeleteBoxRequest("dup-box", false)))
                    .isInstanceOf(Message.ErrorResponse.class);
            // With force -> OK.
            assertThat(roundTrip(handler, new Message.DeleteBoxRequest("dup-box", true)))
                    .isInstanceOf(Message.OkResponse.class);
        }
    }

    @Test
    void invalidRangeGetMapsToErrorResponse() {
        try (CandyboxNode node = new CandyboxNode(1, config(), new InMemoryLedgerStore(),
                new InMemoryCoordinationService(), new ManualClock(1000))) {
            RequestHandler handler = node.requestHandler();
            roundTrip(handler, new Message.CreateBoxRequest("range-box", 1));
            roundTrip(handler, new Message.PutCandyRequest("range-box", "k", null, Map.of(), null,
                    bytes("0123456789")));

            Message response = roundTrip(handler,
                    new Message.RangeGetCandyRequest("range-box", "k", 100, 200));
            assertThat(response).isInstanceOf(Message.ErrorResponse.class);
            Message.ErrorResponse error = (Message.ErrorResponse) response;
            assertThat(error.errorType()).isEqualTo("ValidationException");
            assertThat(error.message()).startsWith("InvalidRange:");
        }
    }

    @Test
    void listingAndMaintenanceCandyOperationsDispatch() {
        try (CandyboxNode node = new CandyboxNode(1, config(), new InMemoryLedgerStore(),
                new InMemoryCoordinationService(), new ManualClock(1000))) {
            RequestHandler handler = node.requestHandler();
            roundTrip(handler, new Message.CreateBoxRequest("ops-box", 1));
            for (String k : List.of("a", "b", "c")) {
                roundTrip(handler, new Message.PutCandyRequest("ops-box", k, null, Map.of(), null,
                        bytes(k)));
            }

            // ListBoxes (cluster-wide-ish: this node's owned Boxes).
            Message boxes = roundTrip(handler, new Message.ListBoxesRequest());
            assertThat(((Message.ListBoxesResponse) boxes).boxes()).contains("ops-box");

            // Reverse, ranged listing exercises the toScanQuery direction/bounds mapping.
            Message listed = roundTrip(handler, new Message.ListCandiesRequest("ops-box", 0, null, null,
                    100, "a", "c", true));
            assertThat(listed).isInstanceOf(Message.ListCandiesResponse.class);

            // Copy then rename round-trips through HeadCandyResponse.
            assertThat(roundTrip(handler, new Message.CopyCandyRequest("ops-box", "a", "a-copy", null)))
                    .isInstanceOf(Message.HeadCandyResponse.class);
            assertThat(roundTrip(handler, new Message.RenameCandyRequest("ops-box", "b", "b-moved", null)))
                    .isInstanceOf(Message.HeadCandyResponse.class);

            // Range delete (window form) returns OK.
            assertThat(roundTrip(handler, new Message.DeleteRangeRequest("ops-box", 0, null, "a", "c")))
                    .isInstanceOf(Message.OkResponse.class);
        }
    }

    @Test
    void getLargerThanAFrameIsRefusedUnreadButRangesAreServed() {
        int inline = 1000;
        CandyboxConfig config = CandyboxConfig.builder().multipartMinPartBytes(0)
                .maxFrameSizeBytes(Message.INLINE_DATA_OVERHEAD_BYTES + inline).build();
        try (CandyboxNode node = new CandyboxNode(1, config, new InMemoryLedgerStore(),
                new InMemoryCoordinationService(), new ManualClock(1000))) {
            RequestHandler handler = node.requestHandler();
            roundTrip(handler, new Message.CreateBoxRequest("big-box", 1));
            String uploadId = ((Message.CreateMultipartUploadResponse) roundTrip(handler,
                    new Message.CreateMultipartUploadRequest("big-box", "obj", null, Map.of())))
                    .uploadId();
            byte[] part = new byte[800];
            java.util.Arrays.fill(part, (byte) 'x');
            int crc1 = ((Message.UploadPartResponse) roundTrip(handler,
                    new Message.UploadPartRequest("big-box", "obj", uploadId, 1, part))).crc32c();
            int crc2 = ((Message.UploadPartResponse) roundTrip(handler,
                    new Message.UploadPartRequest("big-box", "obj", uploadId, 2, part))).crc32c();
            roundTrip(handler, new Message.CompleteMultipartUploadRequest("big-box", "obj", uploadId,
                    List.of(new Message.CompletedPart(1, crc1), new Message.CompletedPart(2, crc2)),
                    null));

            Message get = roundTrip(handler, new Message.GetCandyRequest("big-box", "obj"));
            assertThat(get).isInstanceOf(Message.ErrorResponse.class);
            assertThat(((Message.ErrorResponse) get).errorType()).isEqualTo("LimitExceededException");

            Message tooWide = roundTrip(handler,
                    new Message.RangeGetCandyRequest("big-box", "obj", 0, inline));
            assertThat(((Message.ErrorResponse) tooWide).errorType())
                    .isEqualTo("LimitExceededException");

            Message slice = roundTrip(handler,
                    new Message.RangeGetCandyRequest("big-box", "obj", 600, 600 + inline - 1));
            assertThat(((Message.CandyDataResponse) slice).data()).hasSize(inline);
            assertThat(((Message.CandyDataResponse) slice).totalLength()).isEqualTo(1600);
        }
    }

    @Test
    void multipartDispatchIncludingListings() {
        try (CandyboxNode node = new CandyboxNode(1, config(), new InMemoryLedgerStore(),
                new InMemoryCoordinationService(), new ManualClock(1000))) {
            RequestHandler handler = node.requestHandler();
            roundTrip(handler, new Message.CreateBoxRequest("mp-box", 1));

            Message created = roundTrip(handler, new Message.CreateMultipartUploadRequest(
                    "mp-box", "obj", "text/plain", Map.of()));
            String uploadId = ((Message.CreateMultipartUploadResponse) created).uploadId();

            Message up1 = roundTrip(handler,
                    new Message.UploadPartRequest("mp-box", "obj", uploadId, 1, bytes("hello ")));
            Message up2 = roundTrip(handler,
                    new Message.UploadPartRequest("mp-box", "obj", uploadId, 2, bytes("world")));
            int crc1 = ((Message.UploadPartResponse) up1).crc32c();
            int crc2 = ((Message.UploadPartResponse) up2).crc32c();

            // ListParts and ListMultipartUploads dispatch.
            Message parts = roundTrip(handler,
                    new Message.ListPartsRequest("mp-box", "obj", uploadId, 0, 100));
            assertThat(((Message.ListPartsResponse) parts).parts()).hasSize(2);

            Message uploads = roundTrip(handler, new Message.ListMultipartUploadsRequest(
                    "mp-box", 0, null, null, null, 100));
            assertThat(((Message.ListMultipartUploadsResponse) uploads).uploads()).hasSize(1);

            // Complete and read back the assembled object.
            Message done = roundTrip(handler, new Message.CompleteMultipartUploadRequest("mp-box", "obj",
                    uploadId, List.of(new Message.CompletedPart(1, crc1), new Message.CompletedPart(2, crc2)),
                    null));
            assertThat(done).isInstanceOf(Message.HeadCandyResponse.class);
            Message get = roundTrip(handler, new Message.GetCandyRequest("mp-box", "obj"));
            assertThat(new String(((Message.CandyDataResponse) get).data(), StandardCharsets.UTF_8))
                    .isEqualTo("hello world");

            // A fresh upload that we then abort exercises the abort dispatch path.
            Message created2 = roundTrip(handler, new Message.CreateMultipartUploadRequest(
                    "mp-box", "obj2", null, Map.of()));
            String upload2 = ((Message.CreateMultipartUploadResponse) created2).uploadId();
            assertThat(roundTrip(handler, new Message.AbortMultipartUploadRequest("mp-box", "obj2", upload2)))
                    .isInstanceOf(Message.OkResponse.class);
        }
    }

    @Test
    void listMultipartUploadsHonoursPrefixMarkersAndPaging() {
        try (CandyboxNode node = new CandyboxNode(1, config(), new InMemoryLedgerStore(),
                new InMemoryCoordinationService(), new ManualClock(1000))) {
            RequestHandler handler = node.requestHandler();
            roundTrip(handler, new Message.CreateBoxRequest("mpu-box", 1));
            // Uploads on three keys, plus two on the same key to exercise the uploadId tie-break.
            roundTrip(handler, new Message.CreateMultipartUploadRequest("mpu-box", "p/a", null, Map.of()));
            roundTrip(handler, new Message.CreateMultipartUploadRequest("mpu-box", "p/b", null, Map.of()));
            roundTrip(handler, new Message.CreateMultipartUploadRequest("mpu-box", "q/a", null, Map.of()));

            // Prefix narrows to the "p/" keys only.
            Message prefixed = roundTrip(handler, new Message.ListMultipartUploadsRequest(
                    "mpu-box", 0, "p/", null, null, 100));
            assertThat(((Message.ListMultipartUploadsResponse) prefixed).uploads())
                    .extracting(Message.InProgressUpload::key).containsExactlyInAnyOrder("p/a", "p/b");

            // keyMarker drops uploads whose key sorts before it.
            Message afterMarker = roundTrip(handler, new Message.ListMultipartUploadsRequest(
                    "mpu-box", 0, null, "p/b", null, 100));
            assertThat(((Message.ListMultipartUploadsResponse) afterMarker).uploads())
                    .extracting(Message.InProgressUpload::key).doesNotContain("p/a");

            // maxUploads forces truncation and a continuation marker.
            Message page = roundTrip(handler, new Message.ListMultipartUploadsRequest(
                    "mpu-box", 0, null, null, null, 1));
            Message.ListMultipartUploadsResponse paged = (Message.ListMultipartUploadsResponse) page;
            assertThat(paged.uploads()).hasSize(1);
            assertThat(paged.nextKeyMarker()).isNotNull();
            assertThat(paged.nextUploadIdMarker()).isNotNull();
        }
    }

    @Test
    void listMultipartUploadsPagesInKeyOrderRegardlessOfCreationOrder() {
        try (CandyboxNode node = new CandyboxNode(1, config(), new InMemoryLedgerStore(),
                new InMemoryCoordinationService(), new ManualClock(1000))) {
            RequestHandler handler = node.requestHandler();
            roundTrip(handler, new Message.CreateBoxRequest("order-box", 1));
            List<String> created = new java.util.ArrayList<>();
            for (String key : List.of("z", "m", "a", "m")) {
                Message r = roundTrip(handler, new Message.CreateMultipartUploadRequest(
                        "order-box", key, null, Map.of()));
                created.add(key + "/" + ((Message.CreateMultipartUploadResponse) r).uploadId());
            }
            List<String> expected = new java.util.ArrayList<>(created);
            expected.sort(null);

            List<String> seen = new java.util.ArrayList<>();
            String keyMarker = null;
            String uploadIdMarker = null;
            do {
                Message.ListMultipartUploadsResponse page = (Message.ListMultipartUploadsResponse)
                        roundTrip(handler, new Message.ListMultipartUploadsRequest(
                                "order-box", 0, null, keyMarker, uploadIdMarker, 1));
                page.uploads().forEach(u -> seen.add(u.key() + "/" + u.uploadId()));
                keyMarker = page.nextKeyMarker();
                uploadIdMarker = page.nextUploadIdMarker();
            } while (keyMarker != null);
            assertThat(seen).containsExactlyElementsOf(expected);

            // key-marker alone lists only keys strictly after it.
            Message.ListMultipartUploadsResponse afterM = (Message.ListMultipartUploadsResponse)
                    roundTrip(handler, new Message.ListMultipartUploadsRequest(
                            "order-box", 0, null, "m", null, 100));
            assertThat(afterM.uploads()).extracting(Message.InProgressUpload::key)
                    .containsExactly("z");
        }
    }

    @Test
    void listPartsHonoursMarkerAndPaging() {
        try (CandyboxNode node = new CandyboxNode(1, config(), new InMemoryLedgerStore(),
                new InMemoryCoordinationService(), new ManualClock(1000))) {
            RequestHandler handler = node.requestHandler();
            roundTrip(handler, new Message.CreateBoxRequest("lp-box", 1));
            Message created = roundTrip(handler, new Message.CreateMultipartUploadRequest(
                    "lp-box", "obj", null, Map.of()));
            String uploadId = ((Message.CreateMultipartUploadResponse) created).uploadId();
            for (int pn = 1; pn <= 3; pn++) {
                roundTrip(handler, new Message.UploadPartRequest("lp-box", "obj", uploadId, pn,
                        bytes("part" + pn)));
            }
            // partNumberMarker skips part 1; maxParts=1 truncates and yields a next cursor.
            Message page = roundTrip(handler,
                    new Message.ListPartsRequest("lp-box", "obj", uploadId, 1, 1));
            Message.ListPartsResponse parts = (Message.ListPartsResponse) page;
            assertThat(parts.parts()).extracting(Message.UploadedPart::partNumber).containsExactly(2);
            assertThat(parts.nextPartNumberMarker()).isEqualTo(2);

            // ListParts on an unknown upload is NotFound.
            assertThat(roundTrip(handler, new Message.ListPartsRequest("lp-box", "obj", "no-upload", 0, 10)))
                    .isInstanceOf(Message.NotFoundResponse.class);
        }
    }

    @Test
    void objectAclGetSetRoundTripsAndRejectsMalformedGrants() {
        try (CandyboxNode node = new CandyboxNode(1, config(), new InMemoryLedgerStore(),
                new InMemoryCoordinationService(), new ManualClock(1000))) {
            RequestHandler handler = node.requestHandler();
            roundTrip(handler, new Message.CreateBoxRequest("acl-box", 1));
            roundTrip(handler, new Message.PutCandyRequest("acl-box", "k", null, Map.of(), null,
                    bytes("v")));

            // Set a valid owner + grant, then read it back.
            assertThat(roundTrip(handler, new Message.SetCandyAclRequest("acl-box", "k", "User:alice",
                    List.of("AllUsers:READ")))).isInstanceOf(Message.OkResponse.class);
            Message acl = roundTrip(handler, new Message.GetCandyAclRequest("acl-box", "k"));
            Message.CandyAclResponse aclResp = (Message.CandyAclResponse) acl;
            assertThat(aclResp.owner()).isEqualTo("User:alice");
            assertThat(aclResp.grants()).isNotEmpty();

            // A malformed grant string is a validation error, not a crash.
            assertThat(roundTrip(handler, new Message.SetCandyAclRequest("acl-box", "k", "User:alice",
                    List.of("this-is-not-a-grant")))).isInstanceOf(Message.ErrorResponse.class);
        }
    }

    @Test
    void putWithMalformedGrantIsAValidationError() {
        try (CandyboxNode node = new CandyboxNode(1, config(), new InMemoryLedgerStore(),
                new InMemoryCoordinationService(), new ManualClock(1000))) {
            RequestHandler handler = node.requestHandler();
            roundTrip(handler, new Message.CreateBoxRequest("put-acl-box", 1));
            // The 8-arg PutCandyRequest carries request grants; a malformed one trips effectiveAcl.
            Message response = roundTrip(handler, new Message.PutCandyRequest("put-acl-box", "k", null,
                    Map.of(), null, bytes("v"), null, List.of("bogus-grant")));
            assertThat(response).isInstanceOf(Message.ErrorResponse.class);
        }
    }

    @Test
    void uploadPartCopySamePartitionCopiesAByteRange() {
        try (CandyboxNode node = new CandyboxNode(1, config(), new InMemoryLedgerStore(),
                new InMemoryCoordinationService(), new ManualClock(1000))) {
            RequestHandler handler = node.requestHandler();
            roundTrip(handler, new Message.CreateBoxRequest("upc-box", 1)); // single partition
            roundTrip(handler, new Message.PutCandyRequest("upc-box", "src", null, Map.of(), null,
                    bytes("hello candybox")));
            Message created = roundTrip(handler, new Message.CreateMultipartUploadRequest(
                    "upc-box", "dst", null, Map.of()));
            String uploadId = ((Message.CreateMultipartUploadResponse) created).uploadId();

            Message copied = roundTrip(handler, new Message.UploadPartCopyRequest(
                    "upc-box", "dst", uploadId, 1, "src", 6, 13)); // "candybox"
            Message.UploadPartResponse part = (Message.UploadPartResponse) copied;
            assertThat(part.partLength()).isEqualTo(8);

            Message done = roundTrip(handler, new Message.CompleteMultipartUploadRequest("upc-box", "dst",
                    uploadId, List.of(new Message.CompletedPart(1, part.crc32c())), null));
            assertThat(done).isInstanceOf(Message.HeadCandyResponse.class);
            Message get = roundTrip(handler, new Message.GetCandyRequest("upc-box", "dst"));
            assertThat(new String(((Message.CandyDataResponse) get).data(), StandardCharsets.UTF_8))
                    .isEqualTo("candybox");
        }
    }
}
