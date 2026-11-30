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
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import me.predatorray.candybox.bookkeeper.fake.InMemoryLedgerStore;
import me.predatorray.candybox.common.BoxName;
import me.predatorray.candybox.common.CandyKey;
import me.predatorray.candybox.common.ManualClock;
import me.predatorray.candybox.common.Partitioning;
import me.predatorray.candybox.common.auth.Grant;
import me.predatorray.candybox.common.auth.ObjectAcl;
import me.predatorray.candybox.common.auth.Operation;
import me.predatorray.candybox.common.auth.Principal;
import me.predatorray.candybox.common.auth.StandardAuthorizer;
import me.predatorray.candybox.common.config.CandyboxConfig;
import me.predatorray.candybox.common.exception.CandyNotFoundException;
import me.predatorray.candybox.coordination.fake.InMemoryCoordinationService;
import me.predatorray.candybox.lsm.engine.BoxEngine;
import me.predatorray.candybox.protocol.Frame;
import me.predatorray.candybox.protocol.Message;
import me.predatorray.candybox.protocol.MessageCodec;
import me.predatorray.candybox.protocol.Opcode;
import me.predatorray.candybox.protocol.transport.ConnectionContext;
import me.predatorray.candybox.protocol.transport.RequestHandler;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/**
 * Authorization end-to-end through {@link NodeRequestHandler}: per-Box ACLs (owner, grants, the
 * AllUsers/AuthenticatedUsers groups), the cluster policy, Box-list filtering, the ACL management
 * opcodes, and the {@code RESPONSE_ACCESS_DENIED} mapping — all against the in-memory fakes.
 */
class AuthorizationTest {

    private static final MessageCodec CODEC = new MessageCodec();
    private static final Principal ALICE = Principal.user("alice");
    private static final Principal BOB = Principal.user("bob");

    private static CandyboxConfig config() {
        return CandyboxConfig.builder().multipartMinPartBytes(0).build();
    }

    private static CandyboxNode newAuthorizedNode() {
        CandyboxNode node = new CandyboxNode(1, config(), new InMemoryLedgerStore(),
                new InMemoryCoordinationService(), new ManualClock(1000));
        node.authorizer(new StandardAuthorizer(List.of("Admin:ops"),
                box -> node.aclStore().get(box)));
        return node;
    }

    private static Message call(RequestHandler handler, Principal principal, Message request) {
        ConnectionContext context = new ConnectionContext();
        if (principal != null) {
            context.authenticated(principal);
        }
        Frame response = handler.handle(context, CODEC.encode(request));
        return CODEC.decode(response);
    }

    private static String keyIn(int partition, int partitions, String tag) {
        for (int i = 0; ; i++) {
            if (Partitioning.partitionOf(tag + i, partitions) == partition) {
                return tag + i;
            }
        }
    }

    private static Message.PutCandyRequest put(String box, String key) {
        return new Message.PutCandyRequest(box, key, null, null, null,
                "v".getBytes(StandardCharsets.UTF_8));
    }

    @Test
    void creatorOwnsTheBoxAndOthersAreDeniedByDefault() {
        try (CandyboxNode node = newAuthorizedNode()) {
            RequestHandler handler = node.requestHandler();
            assertThat(call(handler, ALICE, new Message.CreateBoxRequest("photos", 1)))
                    .isInstanceOf(Message.OkResponse.class);
            // The creator can write and read ...
            assertThat(call(handler, ALICE, put("photos", "k")))
                    .isInstanceOf(Message.OkResponse.class);
            assertThat(call(handler, ALICE, new Message.GetCandyRequest("photos", "k")))
                    .isInstanceOf(Message.CandyDataResponse.class);
            // ... another authenticated user is denied, and anonymous too.
            assertThat(call(handler, BOB, new Message.GetCandyRequest("photos", "k")))
                    .isInstanceOf(Message.AccessDeniedResponse.class);
            assertThat(call(handler, null, new Message.GetCandyRequest("photos", "k")))
                    .isInstanceOf(Message.AccessDeniedResponse.class);
        }
    }

    @Test
    void partitionMetadataDoesNotRequireBoxReadButDataOperationsStillDo() {
        try (CandyboxNode node = newAuthorizedNode()) {
            RequestHandler handler = node.requestHandler();
            call(handler, ALICE, new Message.CreateBoxRequest("private-box", 3));
            call(handler, ALICE, put("private-box", "k"));
            for (Principal principal : new Principal[] {BOB, null}) {
                // Clients need this routing metadata before the owner can check object grants.
                assertThat(call(handler, principal, new Message.BoxInfoRequest("private-box")))
                        .isEqualTo(new Message.BoxInfoResponse(3));
                assertThat(call(handler, principal, new Message.GetCandyRequest("private-box", "k")))
                        .isInstanceOf(Message.AccessDeniedResponse.class);
                assertThat(call(handler, principal, new Message.GetCandyRequest("private-box", "missing")))
                        .isInstanceOf(Message.AccessDeniedResponse.class);
                assertThat(call(handler, principal, new Message.HeadBoxRequest("private-box")))
                        .isInstanceOf(Message.AccessDeniedResponse.class);
                assertThat(call(handler, principal, new Message.GetBoxAclRequest("private-box")))
                        .isInstanceOf(Message.AccessDeniedResponse.class);
            }
        }
    }

    @Test
    void grantsOpenTheBoxSelectively() {
        try (CandyboxNode node = newAuthorizedNode()) {
            RequestHandler handler = node.requestHandler();
            call(handler, ALICE, new Message.CreateBoxRequest("shared", 1));
            call(handler, ALICE, put("shared", "k"));

            // Grant bob READ; he can read but not write.
            assertThat(call(handler, ALICE, new Message.SetBoxAclRequest("shared", "User:alice",
                    List.of("User:bob:READ")))).isInstanceOf(Message.OkResponse.class);
            assertThat(call(handler, BOB, new Message.GetCandyRequest("shared", "k")))
                    .isInstanceOf(Message.CandyDataResponse.class);
            assertThat(call(handler, BOB, put("shared", "k2")))
                    .isInstanceOf(Message.AccessDeniedResponse.class);

            // AllUsers:READ opens reads to anonymous as well (the S3 public-read shape).
            call(handler, ALICE, new Message.SetBoxAclRequest("shared", "User:alice",
                    List.of(Grant.of(Grant.ALL_USERS, Operation.READ).toText())));
            assertThat(call(handler, null, new Message.GetCandyRequest("shared", "k")))
                    .isInstanceOf(Message.CandyDataResponse.class);
            assertThat(call(handler, null, put("shared", "k3")))
                    .isInstanceOf(Message.AccessDeniedResponse.class);
        }
    }

    @Test
    void onlyPrincipalsWithReadSeeTheBoxInListings() {
        try (CandyboxNode node = newAuthorizedNode()) {
            RequestHandler handler = node.requestHandler();
            call(handler, ALICE, new Message.CreateBoxRequest("alices", 1));
            call(handler, BOB, new Message.CreateBoxRequest("bobs", 1));

            Message.ListBoxesResponse aliceSees = (Message.ListBoxesResponse)
                    call(handler, ALICE, new Message.ListBoxesRequest());
            assertThat(aliceSees.boxes()).containsExactly("alices");
            Message.ListBoxesResponse bobSees = (Message.ListBoxesResponse)
                    call(handler, BOB, new Message.ListBoxesRequest());
            assertThat(bobSees.boxes()).containsExactly("bobs");
        }
    }

    @Test
    void anonymousMayNotCreateBoxesOrListWhenAuthorized() {
        try (CandyboxNode node = newAuthorizedNode()) {
            RequestHandler handler = node.requestHandler();
            assertThat(call(handler, null, new Message.CreateBoxRequest("nope", 1)))
                    .isInstanceOf(Message.AccessDeniedResponse.class);
            assertThat(call(handler, null, new Message.ListBoxesRequest()))
                    .isInstanceOf(Message.AccessDeniedResponse.class);
        }
    }

    @Test
    void deleteBoxNeedsAdminWhichGrantsCanConfer() {
        try (CandyboxNode node = newAuthorizedNode()) {
            RequestHandler handler = node.requestHandler();
            call(handler, ALICE, new Message.CreateBoxRequest("doomed", 1));
            assertThat(call(handler, BOB, new Message.DeleteBoxRequest("doomed", false)))
                    .isInstanceOf(Message.AccessDeniedResponse.class);
            call(handler, ALICE, new Message.SetBoxAclRequest("doomed", "User:alice",
                    List.of("User:bob:ADMIN")));
            assertThat(call(handler, BOB, new Message.DeleteBoxRequest("doomed", false)))
                    .isInstanceOf(Message.OkResponse.class);
        }
    }

    @Test
    void aclOpsAreThemselvesAuthorized() {
        try (CandyboxNode node = newAuthorizedNode()) {
            RequestHandler handler = node.requestHandler();
            call(handler, ALICE, new Message.CreateBoxRequest("locked", 1));
            // bob cannot read or replace the ACL of a Box he has no grants on.
            assertThat(call(handler, BOB, new Message.GetBoxAclRequest("locked")))
                    .isInstanceOf(Message.AccessDeniedResponse.class);
            assertThat(call(handler, BOB, new Message.SetBoxAclRequest("locked", "User:bob",
                    List.of()))).isInstanceOf(Message.AccessDeniedResponse.class);
            // the owner reads it back.
            Message.BoxAclResponse acl = (Message.BoxAclResponse)
                    call(handler, ALICE, new Message.GetBoxAclRequest("locked"));
            assertThat(acl.owner()).isEqualTo("User:alice");
            assertThat(acl.grants()).isEmpty();
        }
    }

    @Test
    void superUsersBypassAclsEntirely() {
        try (CandyboxNode node = newAuthorizedNode()) {
            RequestHandler handler = node.requestHandler();
            call(handler, ALICE, new Message.CreateBoxRequest("private", 1));
            Principal ops = new Principal(Principal.TYPE_ADMIN, "ops");
            assertThat(call(handler, ops, put("private", "k")))
                    .isInstanceOf(Message.OkResponse.class);
            assertThat(call(handler, ops, new Message.DeleteBoxRequest("private", true)))
                    .isInstanceOf(Message.OkResponse.class);
        }
    }

    @Test
    void deletingABoxDropsItsAclDocument() {
        InMemoryCoordinationService coordination = new InMemoryCoordinationService();
        try (CandyboxNode node = new CandyboxNode(1, config(), new InMemoryLedgerStore(),
                coordination, new ManualClock(1000))) {
            node.authorizer(new StandardAuthorizer(List.of(), box -> node.aclStore().get(box)));
            RequestHandler handler = node.requestHandler();
            call(handler, ALICE, new Message.CreateBoxRequest("gone", 1));
            assertThat(coordination.get("acls/gone")).isPresent();
            call(handler, ALICE, new Message.DeleteBoxRequest("gone", true));
            assertThat(coordination.get("acls/gone")).isEmpty();
        }
    }

    @Test
    void writesStampTheConnectionPrincipalAsObjectOwner() {
        try (CandyboxNode node = newAuthorizedNode()) {
            RequestHandler handler = node.requestHandler();
            call(handler, ALICE, new Message.CreateBoxRequest("owned", 1));
            call(handler, ALICE, put("owned", "k"));
            Message.CandyAclResponse acl = (Message.CandyAclResponse)
                    call(handler, ALICE, new Message.GetCandyAclRequest("owned", "k"));
            assertThat(acl.owner()).isEqualTo("User:alice");
            assertThat(acl.grants()).isEmpty();
        }
    }

    @Test
    void objectGrantsOpenSingleObjectsInAPrivateBox() {
        try (CandyboxNode node = newAuthorizedNode()) {
            RequestHandler handler = node.requestHandler();
            call(handler, ALICE, new Message.CreateBoxRequest("mostly-private", 1));
            call(handler, ALICE, put("mostly-private", "secret"));
            // A PUT carrying grants — the S3 `x-amz-acl: public-read` shape.
            call(handler, ALICE, new Message.PutCandyRequest("mostly-private", "public", null,
                    null, null, "v".getBytes(StandardCharsets.UTF_8), null,
                    List.of("AllUsers:READ")));

            // The granted object is readable by bob and by anonymous; the other is not.
            assertThat(call(handler, BOB, new Message.GetCandyRequest("mostly-private", "public")))
                    .isInstanceOf(Message.CandyDataResponse.class);
            assertThat(call(handler, null, new Message.GetCandyRequest("mostly-private", "public")))
                    .isInstanceOf(Message.CandyDataResponse.class);
            assertThat(call(handler, BOB, new Message.GetCandyRequest("mostly-private", "secret")))
                    .isInstanceOf(Message.AccessDeniedResponse.class);
            // Object grants never open writes (bucket WRITE governs).
            assertThat(call(handler, BOB, put("mostly-private", "public")))
                    .isInstanceOf(Message.AccessDeniedResponse.class);
            // And a missing object resolves to AccessDenied, not NotFound (no existence leak).
            assertThat(call(handler, BOB, new Message.GetCandyRequest("mostly-private", "nope")))
                    .isInstanceOf(Message.AccessDeniedResponse.class);
        }
    }

    @Test
    void objectGrantChecksFollowPartitionHandover() {
        ManualClock clock = new ManualClock(1000);
        InMemoryCoordinationService coordination = new InMemoryCoordinationService(clock);
        CandyboxConfig config = CandyboxConfig.builder().leaseRenewIntervalMillis(0).build();
        try (InMemoryLedgerStore store = new InMemoryLedgerStore();
                CandyboxNode oldOwner = new CandyboxNode(1, config, store, coordination, clock);
                CandyboxNode newOwner = new CandyboxNode(2, config, store, coordination, clock)) {
            for (CandyboxNode node : List.of(oldOwner, newOwner)) {
                node.authorizer(new StandardAuthorizer(List.of(), box -> node.aclStore().get(box)));
            }
            String box = "grant-handover";
            RequestHandler stale = oldOwner.requestHandler();
            call(stale, ALICE, new Message.CreateBoxRequest(box, 1));
            // WRITE lets copy/move requests reach their source-READ check; no Box READ or ACP.
            call(stale, ALICE, new Message.SetBoxAclRequest(box, "User:alice",
                    List.of("User:bob:WRITE")));
            call(stale, ALICE, new Message.PutCandyRequest(box, "src", null, Map.of(), null,
                    "v".getBytes(StandardCharsets.UTF_8), null,
                    List.of("User:bob:READ+READ_ACP+WRITE_ACP")));
            call(stale, ALICE, put(box, "secret"));
            assertThat(call(stale, BOB, new Message.GetCandyRequest(box, "src")))
                    .isInstanceOf(Message.CandyDataResponse.class);
            assertThat(call(stale, BOB, new Message.GetCandyAclRequest(box, "src")))
                    .isInstanceOf(Message.CandyAclResponse.class);

            List<Message> requests = List.of(
                    new Message.GetCandyRequest(box, "src"),
                    new Message.RangeGetCandyRequest(box, "src", 0, 0),
                    new Message.HeadCandyRequest(box, "src"),
                    new Message.GetCandyAclRequest(box, "src"),
                    new Message.SetCandyAclRequest(box, "src", "User:alice", List.of()),
                    new Message.CopyCandyRequest(box, "src", "dst", null),
                    new Message.GetCandyLocatorRequest(box, "src"),
                    new Message.UploadPartCopyRequest(box, "dst", "upload", 1, "src", -1, -1),
                    new Message.RenameCandyRequest(box, "src", "dst", null),
                    new Message.PrepareRenameRequest(box, "src", "dst", 0, "rename"));
            oldOwner.releasePartitionForHandover(BoxName.of(box), 0);
            for (Message request : requests) {
                assertThat(call(stale, BOB, request)).as(request.opcode().toString())
                        .isInstanceOf(Message.UnavailableResponse.class);
            }
            newOwner.openPartition(BoxName.of(box), 0);
            for (Message request : requests) {
                assertThat(call(stale, BOB, request)).as(request.opcode().toString())
                        .isEqualTo(new Message.MovedResponse(2));
            }
            RequestHandler current = newOwner.requestHandler();
            assertThat(call(current, BOB, new Message.GetCandyRequest(box, "src")))
                    .isInstanceOf(Message.CandyDataResponse.class);
            // Ownership is routing metadata; only the owner can decide the object's grants.
            for (String key : List.of("secret", "missing")) {
                assertThat(call(stale, BOB, new Message.GetCandyRequest(box, key)))
                        .isEqualTo(new Message.MovedResponse(2));
                assertThat(call(current, BOB, new Message.GetCandyRequest(box, key)))
                        .isInstanceOf(Message.AccessDeniedResponse.class);
            }
            assertThat(call(current, BOB, new Message.GetCandyRequest(box, "")))
                    .isInstanceOf(Message.AccessDeniedResponse.class);
        }
    }

    @Test
    void missingBoxDuringObjectGrantLookupMapsToNotFound() {
        try (CandyboxNode node = newAuthorizedNode()) {
            assertThat(call(node.requestHandler(), null,
                    new Message.GetCandyRequest("absent-box", "k")))
                    .isInstanceOf(Message.NotFoundResponse.class);
        }
    }

    @Test
    void setCandyAclRewritesGrantsWithoutMovingBytes() {
        try (CandyboxNode node = newAuthorizedNode()) {
            RequestHandler handler = node.requestHandler();
            call(handler, ALICE, new Message.CreateBoxRequest("flip", 1));
            call(handler, ALICE, put("flip", "k"));
            assertThat(call(handler, BOB, new Message.GetCandyRequest("flip", "k")))
                    .isInstanceOf(Message.AccessDeniedResponse.class);

            assertThat(call(handler, ALICE, new Message.SetCandyAclRequest("flip", "k",
                    "User:alice", List.of("AllUsers:READ"))))
                    .isInstanceOf(Message.OkResponse.class);
            Message.CandyDataResponse data = (Message.CandyDataResponse)
                    call(handler, BOB, new Message.GetCandyRequest("flip", "k"));
            assertThat(data.data()).isEqualTo("v".getBytes(StandardCharsets.UTF_8));

            // Revoking flips it back (the locator rewrite is LWW-newer).
            call(handler, ALICE, new Message.SetCandyAclRequest("flip", "k", "User:alice",
                    List.of()));
            assertThat(call(handler, BOB, new Message.GetCandyRequest("flip", "k")))
                    .isInstanceOf(Message.AccessDeniedResponse.class);
        }
    }

    @Test
    void objectOwnerCanManageItsAclEvenWithoutBoxAcp() {
        try (CandyboxNode node = newAuthorizedNode()) {
            RequestHandler handler = node.requestHandler();
            call(handler, ALICE, new Message.CreateBoxRequest("shared-writes", 1));
            call(handler, ALICE, new Message.SetBoxAclRequest("shared-writes", "User:alice",
                    List.of("User:bob:READ+WRITE")));
            // bob writes his own object; he owns it, so he can read/replace its ACL even though
            // the Box grants him no READ_ACP/WRITE_ACP.
            call(handler, BOB, put("shared-writes", "bobs"));
            Message.CandyAclResponse acl = (Message.CandyAclResponse)
                    call(handler, BOB, new Message.GetCandyAclRequest("shared-writes", "bobs"));
            assertThat(acl.owner()).isEqualTo("User:bob");
            assertThat(call(handler, BOB, new Message.SetCandyAclRequest("shared-writes", "bobs",
                    "User:bob", List.of("AllUsers:READ")))).isInstanceOf(Message.OkResponse.class);
        }
    }

    @Test
    void copyBelongsToTheRequesterWhileRenameKeepsTheAcl() {
        try (CandyboxNode node = newAuthorizedNode()) {
            RequestHandler handler = node.requestHandler();
            call(handler, ALICE, new Message.CreateBoxRequest("movers", 1));
            call(handler, ALICE, new Message.SetBoxAclRequest("movers", "User:alice",
                    List.of("User:bob:READ+WRITE")));
            call(handler, ALICE, new Message.PutCandyRequest("movers", "src", null, null, null,
                    "v".getBytes(StandardCharsets.UTF_8), null, List.of("AllUsers:READ")));

            // bob's copy: owner=bob, source grants NOT inherited (S3 CopyObject semantics).
            call(handler, BOB, new Message.CopyCandyRequest("movers", "src", "bobs-copy", null));
            Message.CandyAclResponse copyAcl = (Message.CandyAclResponse)
                    call(handler, BOB, new Message.GetCandyAclRequest("movers", "bobs-copy"));
            assertThat(copyAcl.owner()).isEqualTo("User:bob");
            assertThat(copyAcl.grants()).isEmpty();

            // alice's rename: the object moves with its owner + grants intact.
            call(handler, ALICE, new Message.RenameCandyRequest("movers", "src", "moved", null));
            Message.CandyAclResponse movedAcl = (Message.CandyAclResponse)
                    call(handler, ALICE, new Message.GetCandyAclRequest("movers", "moved"));
            assertThat(movedAcl.owner()).isEqualTo("User:alice");
            assertThat(movedAcl.grants()).hasSize(1);
        }
    }

    @Test
    void copyingAndRenamingNeedReadOnTheSource() {
        try (CandyboxNode node = newAuthorizedNode()) {
            RequestHandler handler = node.requestHandler();
            call(handler, ALICE, new Message.CreateBoxRequest("vault", 2));
            call(handler, ALICE, new Message.SetBoxAclRequest("vault", "User:alice",
                    List.of("User:bob:WRITE")));
            String secret = keyIn(0, 2, "secret");
            String mine = keyIn(0, 2, "mine");
            String elsewhere = keyIn(1, 2, "elsewhere");
            call(handler, ALICE, put("vault", secret));
            Message.CreateMultipartUploadResponse upload = (Message.CreateMultipartUploadResponse)
                    call(handler, BOB, new Message.CreateMultipartUploadRequest("vault", mine,
                            null, Map.of()));

            // A rename answers with the source's head, so it needs READ just like a copy.
            List<Message> sourceReads = List.of(
                    new Message.CopyCandyRequest("vault", secret, mine, null),
                    new Message.GetCandyLocatorRequest("vault", secret),
                    new Message.UploadPartCopyRequest("vault", mine, upload.uploadId(), 1, secret,
                            -1, -1),
                    new Message.RenameCandyRequest("vault", secret, mine, null),
                    new Message.PrepareRenameRequest("vault", secret, elsewhere, 1, "rename-1"));
            for (Message request : sourceReads) {
                assertThat(call(handler, BOB, request))
                        .as(request.opcode().toString())
                        .isInstanceOf(Message.AccessDeniedResponse.class);
            }
            assertThat(call(handler, ALICE, new Message.GetCandyRequest("vault", mine)))
                    .isInstanceOf(Message.NotFoundResponse.class);
            assertThat(call(handler, ALICE, new Message.GetCandyRequest("vault", secret)))
                    .isInstanceOf(Message.CandyDataResponse.class);

            // The source object's own grants supply READ just as they do for a GET.
            call(handler, ALICE, new Message.SetCandyAclRequest("vault", secret, "User:alice",
                    List.of("User:bob:READ")));
            assertThat(call(handler, BOB, new Message.CopyCandyRequest("vault", secret, mine,
                    null))).isInstanceOf(Message.HeadCandyResponse.class);
            Message.CandyLocatorResponse relay = (Message.CandyLocatorResponse) call(handler, BOB,
                    new Message.GetCandyLocatorRequest("vault", secret));
            assertThat(call(handler, BOB, new Message.ZeroCopyPutRequest("vault", elsewhere, 0,
                    relay.relayToken(), null, List.of(), null)))
                    .isInstanceOf(Message.HeadCandyResponse.class);
            assertThat(call(handler, BOB, new Message.UploadPartCopyRequest("vault", mine,
                    upload.uploadId(), 1, secret, -1, -1)))
                    .isInstanceOf(Message.UploadPartResponse.class);
            assertThat(call(handler, BOB, new Message.PrepareRenameRequest("vault", secret,
                    keyIn(1, 2, "target"), 1, "rename-2")))
                    .isInstanceOf(Message.CandyLocatorResponse.class);

            // A rename keeps the source's owner, so bob cannot take the object over.
            String moved = keyIn(0, 2, "moved");
            assertThat(call(handler, BOB, new Message.RenameCandyRequest("vault", secret, moved,
                    null))).isInstanceOf(Message.HeadCandyResponse.class);
            assertThat(((Message.CandyAclResponse) call(handler, ALICE,
                    new Message.GetCandyAclRequest("vault", moved))).owner())
                    .isEqualTo("User:alice");
        }
    }

    @ParameterizedTest
    @EnumSource(value = Opcode.class, names = {"GET_CANDY", "RANGE_GET_CANDY", "HEAD_CANDY",
            "COPY_CANDY", "RENAME_CANDY", "UPLOAD_PART_COPY", "GET_CANDY_LOCATOR", "PREPARE_RENAME"})
    void sourceReadChecksTheVersionActuallyUsed(Opcode opcode) {
        raceSourceRead(opcode, false);
    }

    @ParameterizedTest
    @EnumSource(value = Opcode.class, names = {"GET_CANDY", "RANGE_GET_CANDY", "HEAD_CANDY",
            "COPY_CANDY", "RENAME_CANDY", "UPLOAD_PART_COPY", "GET_CANDY_LOCATOR", "PREPARE_RENAME"})
    void sourceReadChecksRevokedGrantsBeforeUsingTheSource(Opcode opcode) {
        raceSourceRead(opcode, true);
    }

    private void raceSourceRead(Opcode opcode, boolean revokeOnly) {
        ManualClock clock = new ManualClock(1000);
        AtomicInteger leaseChecks = new AtomicInteger();
        Runnable[] overwrite = {null};
        // The second engine access is dispatch, after the first access checked the old ACL.
        // Run an overwrite there, deterministically opening the former TOCTOU window.
        InMemoryCoordinationService coordination = new InMemoryCoordinationService(() -> {
            if (overwrite[0] != null && leaseChecks.incrementAndGet() == 2) {
                Runnable action = overwrite[0];
                overwrite[0] = null;
                action.run();
            }
            return clock.currentTimeMillis();
        });
        try (CandyboxNode node = new CandyboxNode(1, config(), new InMemoryLedgerStore(),
                coordination, clock)) {
            node.authorizer(new StandardAuthorizer(List.of(), box -> node.aclStore().get(box)));
            RequestHandler handler = node.requestHandler();
            call(handler, ALICE, new Message.CreateBoxRequest("race", 1));
            call(handler, ALICE, new Message.SetBoxAclRequest("race", "User:alice",
                    List.of("User:bob:WRITE")));
            call(handler, ALICE, new Message.PutCandyRequest("race", "src", null, null, null,
                    "public".getBytes(StandardCharsets.UTF_8), null, List.of("User:bob:READ")));
            Message.CreateMultipartUploadResponse upload = (Message.CreateMultipartUploadResponse)
                    call(handler, BOB, new Message.CreateMultipartUploadRequest("race", "dst",
                            null, Map.of()));
            BoxEngine engine = node.engine(BoxName.of("race"), "src");
            Message request = switch (opcode) {
                case GET_CANDY -> new Message.GetCandyRequest("race", "src");
                case RANGE_GET_CANDY -> new Message.RangeGetCandyRequest("race", "src", 0, 5);
                case HEAD_CANDY -> new Message.HeadCandyRequest("race", "src");
                case COPY_CANDY -> new Message.CopyCandyRequest("race", "src", "dst", null);
                case RENAME_CANDY -> new Message.RenameCandyRequest("race", "src", "dst", null);
                case UPLOAD_PART_COPY -> new Message.UploadPartCopyRequest("race", "dst",
                        upload.uploadId(), 1, "src", -1, -1);
                case GET_CANDY_LOCATOR -> new Message.GetCandyLocatorRequest("race", "src");
                case PREPARE_RENAME -> new Message.PrepareRenameRequest("race", "src", "dst",
                        0, "rename-race");
                default -> throw new AssertionError(opcode);
            };
            overwrite[0] = () -> {
                if (revokeOnly) {
                    engine.setCandyAcl(CandyKey.of("src"), new ObjectAcl("User:alice", List.of()));
                } else {
                    engine.putCandy(CandyKey.of("src"), "private".getBytes(StandardCharsets.UTF_8),
                            null, Map.of(), null);
                }
            };

            assertThat(call(handler, BOB, request)).isInstanceOf(Message.AccessDeniedResponse.class);
            assertThat(overwrite[0]).as("overwrite occurred after the old ACL check").isNull();
            assertThat(engine.headCandy(CandyKey.of("src")).contentLength())
                    .isEqualTo(revokeOnly ? 6 : 7);
            assertThatThrownBy(() -> engine.headCandy(CandyKey.of("dst")))
                    .isInstanceOf(CandyNotFoundException.class);
            assertThat(engine.multipartUpload(upload.uploadId()).parts()).isEmpty();
            assertThat(engine.listRenameIntents()).isEmpty();
            assertThat(coordination.children("boxes/race/partitions/0/relays")).isEmpty();
        }
    }

    @Test
    void relayAuthorizationIsPinnedToTheGrantedVersionAndExpires() {
        ManualClock clock = new ManualClock(1000);
        CandyboxConfig config = CandyboxConfig.builder().leaseRenewIntervalMillis(0)
                .ownershipLeaseTtlMillis(1_000_000).renameIntentAbandonMillis(1000).build();
        try (CandyboxNode node = new CandyboxNode(1, config, new InMemoryLedgerStore(),
                new InMemoryCoordinationService(clock), clock)) {
            node.authorizer(new StandardAuthorizer(List.of(), box -> node.aclStore().get(box)));
            RequestHandler handler = node.requestHandler();
            call(handler, ALICE, new Message.CreateBoxRequest("relay-grant", 1));
            call(handler, ALICE, new Message.SetBoxAclRequest("relay-grant", "User:alice",
                    List.of("User:bob:WRITE")));
            call(handler, ALICE, new Message.PutCandyRequest("relay-grant", "src", null, null,
                    null, "public".getBytes(StandardCharsets.UTF_8), null, List.of("User:bob:READ")));
            Message.CandyLocatorResponse granted = (Message.CandyLocatorResponse) call(handler, BOB,
                    new Message.GetCandyLocatorRequest("relay-grant", "src"));
            Message.CandyLocatorResponse expiring = (Message.CandyLocatorResponse) call(handler, BOB,
                    new Message.GetCandyLocatorRequest("relay-grant", "src"));

            call(handler, ALICE, new Message.SetCandyAclRequest("relay-grant", "src", "User:alice",
                    List.of()));
            call(handler, ALICE, new Message.PutCandyRequest("relay-grant", "src", null, null,
                    null, "private".getBytes(StandardCharsets.UTF_8)));
            assertThat(call(handler, BOB, new Message.GetCandyLocatorRequest("relay-grant", "src")))
                    .isInstanceOf(Message.AccessDeniedResponse.class);
            // An already minted relay is a bounded capability for precisely the granted version.
            assertThat(call(handler, BOB, new Message.ZeroCopyPutRequest("relay-grant", "copy", 0,
                    granted.relayToken(), null, List.of(), null)))
                    .isInstanceOf(Message.HeadCandyResponse.class);
            Message.CandyDataResponse copy = (Message.CandyDataResponse) call(handler, BOB,
                    new Message.GetCandyRequest("relay-grant", "copy"));
            assertThat(copy.data()).isEqualTo("public".getBytes(StandardCharsets.UTF_8));

            clock.advance(501); // only half the abandonment window is consumable
            assertThat(call(handler, BOB, new Message.ZeroCopyPutRequest("relay-grant", "expired", 0,
                    expiring.relayToken(), null, List.of(), null)))
                    .isInstanceOf(Message.ErrorResponse.class);
            assertThatThrownBy(() -> node.engine(BoxName.of("relay-grant"), "expired")
                    .headCandy(CandyKey.of("expired"))).isInstanceOf(CandyNotFoundException.class);
        }
    }

    @Test
    void ownerOverrideIsOnlyHonoredFromSuperPrincipals() {
        try (CandyboxNode node = newAuthorizedNode()) {
            RequestHandler handler = node.requestHandler();
            Principal gateway = new Principal(Principal.TYPE_ADMIN, "ops"); // super in this setup
            call(handler, ALICE, new Message.CreateBoxRequest("fronted", 1));

            // The super-principal writes on behalf of bob: bob owns the object.
            call(handler, gateway, new Message.PutCandyRequest("fronted", "via-gw", null, null,
                    null, "v".getBytes(StandardCharsets.UTF_8), "User:bob", List.of()));
            Message.CandyAclResponse viaGw = (Message.CandyAclResponse)
                    call(handler, ALICE, new Message.GetCandyAclRequest("fronted", "via-gw"));
            assertThat(viaGw.owner()).isEqualTo("User:bob");

            // A regular user claiming someone else's identity is ignored: they own it themselves.
            call(handler, ALICE, new Message.PutCandyRequest("fronted", "spoofed", null, null,
                    null, "v".getBytes(StandardCharsets.UTF_8), "User:bob", List.of()));
            Message.CandyAclResponse spoofed = (Message.CandyAclResponse)
                    call(handler, ALICE, new Message.GetCandyAclRequest("fronted", "spoofed"));
            assertThat(spoofed.owner()).isEqualTo("User:alice");
        }
    }

    @Test
    void crossPartitionRenameKeepsTheSourceAclWhateverTheRequestClaims() {
        try (CandyboxNode node = newAuthorizedNode()) {
            RequestHandler handler = node.requestHandler();
            call(handler, ALICE, new Message.CreateBoxRequest("xpart", 2));
            call(handler, ALICE, new Message.SetBoxAclRequest("xpart", "User:alice",
                    List.of("User:bob:READ+WRITE")));
            String src = keyIn(0, 2, "src");
            String dst = keyIn(1, 2, "dst");
            call(handler, BOB, put("xpart", src));

            Message.CandyLocatorResponse relay = (Message.CandyLocatorResponse) call(handler, BOB,
                    new Message.PrepareRenameRequest("xpart", src, dst, 1, "rename-1"));
            // bob claims alice owns the destination; a rename's ACL comes from the source alone.
            assertThat(call(handler, BOB, new Message.ZeroCopyPutRequest("xpart", dst, 0,
                    relay.relayToken(), "User:alice", List.of("AllUsers:READ"), "rename-1")))
                    .isInstanceOf(Message.HeadCandyResponse.class);
            Message.CandyAclResponse acl = (Message.CandyAclResponse)
                    call(handler, ALICE, new Message.GetCandyAclRequest("xpart", dst));
            assertThat(acl.owner()).isEqualTo("User:bob");
            assertThat(acl.grants()).isEmpty();
        }
    }

    @Test
    void crossPartitionCopyIgnoresAnOwnerClaimFromARegularUser() {
        try (CandyboxNode node = newAuthorizedNode()) {
            RequestHandler handler = node.requestHandler();
            call(handler, ALICE, new Message.CreateBoxRequest("xpart", 2));
            call(handler, ALICE, new Message.SetBoxAclRequest("xpart", "User:alice",
                    List.of("User:bob:READ+WRITE")));
            String src = keyIn(0, 2, "src");
            String dst = keyIn(1, 2, "dst");
            call(handler, ALICE, put("xpart", src));

            Message.CandyLocatorResponse relay = (Message.CandyLocatorResponse)
                    call(handler, BOB, new Message.GetCandyLocatorRequest("xpart", src));
            call(handler, BOB, new Message.ZeroCopyPutRequest("xpart", dst, 0, relay.relayToken(),
                    "User:alice", List.of(), null));
            Message.CandyAclResponse acl = (Message.CandyAclResponse)
                    call(handler, BOB, new Message.GetCandyAclRequest("xpart", dst));
            assertThat(acl.owner()).isEqualTo("User:bob");
        }
    }

    @Test
    void zeroCopyPutOnlyConsumesARelayItsRequesterGotFromThisBox() {
        try (CandyboxNode node = newAuthorizedNode()) {
            RequestHandler handler = node.requestHandler();
            call(handler, ALICE, new Message.CreateBoxRequest("secret", 1));
            call(handler, ALICE, new Message.PutCandyRequest("secret", "k", null, null, null,
                    "top-secret".getBytes(StandardCharsets.UTF_8)));
            call(handler, BOB, new Message.CreateBoxRequest("bobs", 1));
            call(handler, ALICE, new Message.SetBoxAclRequest("secret", "User:alice",
                    List.of("User:bob:WRITE")));
            Message.CandyLocatorResponse alices = (Message.CandyLocatorResponse)
                    call(handler, ALICE, new Message.GetCandyLocatorRequest("secret", "k"));

            // Another Box, another principal, a guessed token, a malformed token: all rejected.
            assertThat(call(handler, BOB, new Message.ZeroCopyPutRequest("bobs", "stolen", 0,
                    alices.relayToken(), null, List.of(), null)))
                    .isInstanceOf(Message.ErrorResponse.class);
            assertThat(call(handler, BOB, new Message.ZeroCopyPutRequest("secret", "stolen", 0,
                    alices.relayToken(), null, List.of(), null)))
                    .isInstanceOf(Message.ErrorResponse.class);
            assertThat(call(handler, BOB, new Message.ZeroCopyPutRequest("bobs", "stolen", 0,
                    UUID.randomUUID().toString(), null, List.of(), null)))
                    .isInstanceOf(Message.ErrorResponse.class);
            assertThat(call(handler, BOB, new Message.ZeroCopyPutRequest("bobs", "stolen", 0,
                    "../../meta", null, List.of(), null)))
                    .isInstanceOf(Message.ErrorResponse.class);
            assertThat(call(handler, BOB, new Message.GetCandyRequest("bobs", "stolen")))
                    .isInstanceOf(Message.NotFoundResponse.class);
            assertThat(call(handler, BOB, new Message.GetCandyRequest("secret", "stolen")))
                    .isInstanceOf(Message.AccessDeniedResponse.class);

            // The requester itself can consume it, exactly once.
            assertThat(call(handler, ALICE, new Message.ZeroCopyPutRequest("secret", "copy", 0,
                    alices.relayToken(), null, List.of(), null)))
                    .isInstanceOf(Message.HeadCandyResponse.class);
            assertThat(call(handler, ALICE, new Message.ZeroCopyPutRequest("secret", "again", 0,
                    alices.relayToken(), null, List.of(), null)))
                    .isInstanceOf(Message.ErrorResponse.class);
        }
    }

    @Test
    void renameRelayOnlyWritesThePreparedDestination() {
        try (CandyboxNode node = newAuthorizedNode()) {
            RequestHandler handler = node.requestHandler();
            call(handler, ALICE, new Message.CreateBoxRequest("xpart", 2));
            String src = keyIn(0, 2, "src");
            String dst = keyIn(1, 2, "dst");
            String other = keyIn(1, 2, "other");
            call(handler, ALICE, put("xpart", src));

            Message.CandyLocatorResponse relay = (Message.CandyLocatorResponse) call(handler, ALICE,
                    new Message.PrepareRenameRequest("xpart", src, dst, 1, "rename-2"));
            assertThat(call(handler, ALICE, new Message.ZeroCopyPutRequest("xpart", other, 0,
                    relay.relayToken(), null, List.of(), "rename-2")))
                    .isInstanceOf(Message.ErrorResponse.class);
            assertThat(call(handler, ALICE, new Message.GetCandyRequest("xpart", other)))
                    .isInstanceOf(Message.NotFoundResponse.class);
        }
    }

    @Test
    void withoutAnAuthorizerEverythingStaysOpen() {
        try (CandyboxNode node = new CandyboxNode(1, config(), new InMemoryLedgerStore(),
                new InMemoryCoordinationService(), new ManualClock(1000))) {
            RequestHandler handler = node.requestHandler();
            assertThat(call(handler, null, new Message.CreateBoxRequest("open", 1)))
                    .isInstanceOf(Message.OkResponse.class);
            assertThat(call(handler, null, put("open", "k")))
                    .isInstanceOf(Message.OkResponse.class);
        }
    }

    /**
     * Issue #241: GetBoxAcl must not answer from a node's ACL cache. Callers (the S3 gateway)
     * cache and invalidate themselves, so a node that still holds a deleted Box's ACL would hand
     * the previous owner's document back for a re-created Box.
     */
    @Test
    void getBoxAclReflectsDeleteAndRecreateDoneThroughAnotherNode() {
        InMemoryCoordinationService coordination = new InMemoryCoordinationService();
        InMemoryLedgerStore ledgers = new InMemoryLedgerStore();
        ManualClock clock = new ManualClock(1000); // frozen: a node cache entry would never expire
        Principal gateway = Principal.parse("Gateway:s3-gw");
        try (CandyboxNode a = new CandyboxNode(1, config(), ledgers, coordination, clock);
             CandyboxNode b = new CandyboxNode(2, config(), ledgers, coordination, clock)) {
            for (CandyboxNode node : List.of(a, b)) {
                node.authorizer(new StandardAuthorizer(List.of("Gateway:s3-gw"),
                        box -> node.aclStore().get(box)));
            }
            RequestHandler viaA = a.requestHandler();
            RequestHandler viaB = b.requestHandler();
            assertThat(call(viaA, ALICE, new Message.CreateBoxRequest("reborn", 1)))
                    .isInstanceOf(Message.OkResponse.class);
            // Warm node B's ACL cache with Alice's document (both paths: authorization + GetBoxAcl).
            assertThat(call(viaB, ALICE, new Message.HeadBoxRequest("reborn")))
                    .isInstanceOf(Message.OkResponse.class);
            assertThat(call(viaB, gateway, new Message.GetBoxAclRequest("reborn")))
                    .isEqualTo(new Message.BoxAclResponse("User:alice", List.of()));

            assertThat(call(viaA, ALICE, new Message.DeleteBoxRequest("reborn", false)))
                    .isInstanceOf(Message.OkResponse.class);
            assertThat(call(viaB, gateway, new Message.GetBoxAclRequest("reborn")))
                    .isInstanceOf(Message.NotFoundResponse.class);

            assertThat(call(viaA, BOB, new Message.CreateBoxRequest("reborn", 1)))
                    .isInstanceOf(Message.OkResponse.class);
            assertThat(call(viaB, gateway, new Message.GetBoxAclRequest("reborn")))
                    .isEqualTo(new Message.BoxAclResponse("User:bob", List.of()));

            // A re-ACL through A is also visible through B straight away.
            assertThat(call(viaA, BOB, new Message.SetBoxAclRequest("reborn", "User:bob",
                    List.of("User:alice:READ")))).isInstanceOf(Message.OkResponse.class);
            assertThat(call(viaB, gateway, new Message.GetBoxAclRequest("reborn")))
                    .isEqualTo(new Message.BoxAclResponse("User:bob", List.of("User:alice:READ")));
        }
    }
}
