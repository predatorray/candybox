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
package me.predatorray.candybox.protocol;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.List;
import java.util.Map;
import me.predatorray.candybox.common.CandyPrecondition;
import me.predatorray.candybox.common.ObjectEtag;
import me.predatorray.candybox.common.ObjectHeaders;
import me.predatorray.candybox.common.ObjectTags;
import me.predatorray.candybox.common.serial.BinaryWriter;
import org.junit.jupiter.api.Test;

class MessageCodecTest {

    private final MessageCodec codec = new MessageCodec();

    private Message roundTrip(Message message) {
        return codec.decode(codec.encode(message));
    }

    @Test void namespaceActionsAndLifecycleRoundTrip() {
        for (var operation : me.predatorray.candybox.common.namespace.NamespaceOperation.values()) {
            var request = new Message.NamespaceRequest("shared", "地址", operation,
                    "", new byte[]{42}, 100, 2, 128, "i/abc/", 7);
            var decoded = (Message.NamespaceRequest) roundTrip(request);
            assertThat(decoded).usingRecursiveComparison().isEqualTo(request);
        }
        var response = new Message.NamespaceResponse("OK",
                new me.predatorray.candybox.common.namespace.NamespaceState(2, 100, 100, 200, false),
                new byte[]{42}, List.of("", "你好"), null);
        assertThat(roundTrip(response)).usingRecursiveComparison().isEqualTo(response);
        assertThat(roundTrip(new Message.CreateNamespaceBoxRequest("shared", 8)))
                .isEqualTo(new Message.CreateNamespaceBoxRequest("shared", 8));
    }

    @Test
    void conditionalRequestsUseVersionThreeAndRoundTripTheirPreconditions() {
        var tag = new CandyPrecondition.ContentTag(0xCAFEBABE, 3);
        var ifMatch = CandyPrecondition.ifMatch(tag);
        var full = new CandyPrecondition(
                new CandyPrecondition.EntityTags(false, List.of(tag,
                        CandyPrecondition.ContentTag.UNMATCHABLE)),
                CandyPrecondition.EntityTags.ANY, 1_000L, CandyPrecondition.NO_DATE);
        List<Message> conditional = List.of(
                new Message.PutCandyRequest("box", "k", "t", Map.of("a", "b"), "tok",
                        new byte[]{1, 2}, "alice", List.of("bob:READ"),
                        CandyPrecondition.MUST_NOT_EXIST),
                new Message.DeleteCandyRequest("box", "k", ifMatch),
                new Message.CopyCandyRequest("box", "s", "d", null, null, List.of(),
                        CandyPrecondition.NONE, full),
                new Message.CopyCandyRequest("box", "s", "d", null, null, List.of(), ifMatch,
                        CandyPrecondition.NONE),
                new Message.CompleteMultipartUploadRequest("box", "k", "u",
                        List.of(new Message.CompletedPart(1, 7)), null, null, List.of(), ifMatch),
                new Message.ZeroCopyPutRequest("box", "d", 1, "relay", null, List.of(), null,
                        CandyPrecondition.MUST_NOT_EXIST),
                new Message.GetCandyLocatorRequest("box", "s", full),
                new Message.UploadPartCopyRequest("box", "d", "u", 1, "s", 0, 9, 5, ifMatch),
                new Message.RangeGetCandyRequest("box", "s", 0, 9, 0, full));
        for (Message request : conditional) {
            assertThat(codec.encode(request).payload()[0]).as(request.opcode().toString())
                    .isEqualTo((byte) 3);
            assertThat(roundTrip(request)).as(request.opcode().toString())
                    .usingRecursiveComparison().isEqualTo(request);
        }
        // Unconditional requests keep their old body versions, so old nodes still accept them.
        for (Message request : List.of(
                new Message.DeleteCandyRequest("box", "k"),
                new Message.CopyCandyRequest("box", "s", "d", null),
                new Message.GetCandyLocatorRequest("box", "s"),
                new Message.ZeroCopyPutRequest("box", "d", 1, "relay", null, List.of(), null))) {
            assertThat(codec.encode(request).payload()[0]).isEqualTo((byte) 1);
            assertThat(roundTrip(request)).isEqualTo(request);
        }
    }

    @Test
    void conditionalBodyVersionIsRejectedOnOtherOpcodesAndBoundsTagLists() {
        var head = new me.predatorray.candybox.common.serial.BinaryWriter(16);
        head.writeByte(3).writeString("box").writeString("k");
        assertThatThrownBy(() -> codec.decode(new Frame(Opcode.HEAD_CANDY, head.toByteArray())))
                .isInstanceOf(ProtocolException.class);

        var oversized = new me.predatorray.candybox.common.serial.BinaryWriter(16);
        oversized.writeByte(3).writeString("box").writeString("k")
                .writeByte(2).writeVarInt(CandyPrecondition.EntityTags.MAX_TAGS + 1);
        assertThatThrownBy(() -> codec.decode(new Frame(Opcode.DELETE_CANDY,
                oversized.toByteArray()))).isInstanceOf(ProtocolException.class);

        // Each listed tag carries a kind byte; a kind this node does not know is rejected, so a
        // newer ETag form can never be compared as if it were a CRC32C tag.
        var unknownKind = new me.predatorray.candybox.common.serial.BinaryWriter(16);
        unknownKind.writeByte(3).writeString("box").writeString("k")
                .writeByte(2).writeVarInt(1).writeByte(2).writeInt(7).writeVarInt(1)
                .writeByte(0).writeLong(CandyPrecondition.NO_DATE)
                .writeLong(CandyPrecondition.NO_DATE);
        assertThatThrownBy(() -> codec.decode(new Frame(Opcode.DELETE_CANDY,
                unknownKind.toByteArray()))).isInstanceOf(ProtocolException.class)
                .hasMessageContaining("entity-tag kind");
    }

    @Test
    void md5EntityTagsRoundTripAsTheirOwnKind() {
        var tags = new CandyPrecondition.EntityTags(false, List.of(
                CandyPrecondition.ContentTag.md5("900150983cd24fb0d6963f7d28e17f72", 0),
                CandyPrecondition.ContentTag.md5("900150983cd24fb0d6963f7d28e17f72", 1),
                new CandyPrecondition.ContentTag(0x1234, 3)));
        var precondition = new CandyPrecondition(tags, tags, CandyPrecondition.NO_DATE,
                CandyPrecondition.NO_DATE);
        var delete = new Message.DeleteCandyRequest("box", "k", precondition);
        assertThat(roundTrip(delete)).isEqualTo(delete);
        var complete = new Message.CompleteMultipartUploadRequest("box", "k", "u",
                List.of(new Message.CompletedPart(1, 7, "00112233445566778899aabbccddeeff", 9)),
                null, null, List.of(), precondition);
        assertThat(roundTrip(complete)).isEqualTo(complete);
    }

    @Test
    void sourceSizePredicatesUseVersionTwoAndNativeRequestsKeepVersionOne() {
        var range = new Message.RangeGetCandyRequest("box", "src", 2, 5, 10);
        var copy = new Message.UploadPartCopyRequest("box", "dst", "upload", 1, "src", 2, 5, 10);
        for (Message request : List.of(range, copy)) {
            assertThat(codec.encode(request).payload()[0]).isEqualTo((byte) 2);
            assertThat(roundTrip(request)).isEqualTo(request);
        }
        for (Message request : List.of(new Message.RangeGetCandyRequest("box", "src", 2, 5),
                new Message.UploadPartCopyRequest("box", "dst", "upload", 1, "src", 2, 5))) {
            assertThat(codec.encode(request).payload()[0]).isEqualTo((byte) 1);
            assertThat(roundTrip(request)).isEqualTo(request);
        }
        // Historical v1 payloads have no predicate field; decoding must supply the disabled default.
        var oldRange = new me.predatorray.candybox.common.serial.BinaryWriter(64);
        oldRange.writeByte(1).writeString("box").writeString("src").writeLong(2).writeLong(5);
        assertThat(codec.decode(new Frame(Opcode.RANGE_GET_CANDY, oldRange.toByteArray())))
                .isEqualTo(new Message.RangeGetCandyRequest("box", "src", 2, 5, 0));
        var oldCopy = new me.predatorray.candybox.common.serial.BinaryWriter(64);
        oldCopy.writeByte(1).writeString("box").writeString("dst").writeString("upload")
                .writeVarInt(1).writeString("src").writeLong(2).writeLong(5);
        assertThat(codec.decode(new Frame(Opcode.UPLOAD_PART_COPY, oldCopy.toByteArray())))
                .isEqualTo(new Message.UploadPartCopyRequest("box", "dst", "upload", 1, "src", 2, 5, 0));
    }

    @Test
    void putCandyRequestRoundTrips() {
        Message.PutCandyRequest req = new Message.PutCandyRequest("my-box", "k/1", "text/plain",
                Map.of("a", "b"), "idem-1", "payload".getBytes());
        Message decoded = roundTrip(req);
        assertThat(decoded).isInstanceOf(Message.PutCandyRequest.class);
        Message.PutCandyRequest out = (Message.PutCandyRequest) decoded;
        assertThat(out.box()).isEqualTo("my-box");
        assertThat(out.key()).isEqualTo("k/1");
        assertThat(out.contentType()).isEqualTo("text/plain");
        assertThat(out.userMetadata()).containsEntry("a", "b");
        assertThat(out.idempotencyToken()).isEqualTo("idem-1");
        assertThat(new String(out.data())).isEqualTo("payload");
    }

    @Test
    void nullableFieldsRoundTrip() {
        Message.PutCandyRequest req = new Message.PutCandyRequest("box-name", "k", null,
                Map.of(), null, new byte[0]);
        Message.PutCandyRequest out = (Message.PutCandyRequest) roundTrip(req);
        assertThat(out.contentType()).isNull();
        assertThat(out.idempotencyToken()).isNull();
        assertThat(out.userMetadata()).isEmpty();
    }

    @Test
    void copyRequestsUseOneVersionPerPreconditionAndReplacementCombination() {
        CandyPrecondition none = CandyPrecondition.NONE;
        CandyPrecondition dst = CandyPrecondition.ifMatch(new CandyPrecondition.ContentTag(7, 1));
        CandyPrecondition src = CandyPrecondition.MUST_NOT_EXIST;
        var replacement = new Message.MetadataReplacement("text/html", Map.of("a", "1"));
        record Case(CandyPrecondition dst, CandyPrecondition src,
                    Message.MetadataReplacement replacement, int version) { }
        for (Case c : List.of(
                new Case(none, none, null, 1),
                new Case(dst, none, null, 3),
                new Case(none, src, null, 3),
                new Case(dst, src, null, 3),
                // A replacing copy also replaces the object headers, so it always uses v5.
                new Case(none, none, replacement, 5),
                new Case(dst, none, replacement, 5),
                new Case(none, src, replacement, 5),
                new Case(dst, src, replacement, 5))) {
            Message.CopyCandyRequest copy = new Message.CopyCandyRequest("box", "s", "d", "t",
                    "User:alice", List.of("User:bob:READ"), c.dst(), c.src(), c.replacement());
            assertThat(codec.encode(copy).payload()[0]).as("copy %s", c).isEqualTo((byte) c.version());
            assertThat(roundTrip(copy)).as("copy %s", c).isEqualTo(copy);

            if (c.src() == none) { // a zero-copy put carries only the destination precondition
                Message.ZeroCopyPutRequest put = new Message.ZeroCopyPutRequest("box", "d", 2,
                        "relay", "User:alice", List.of(), "t", c.dst(), c.replacement());
                assertThat(codec.encode(put).payload()[0]).as("put %s", c)
                        .isEqualTo((byte) c.version());
                assertThat(roundTrip(put)).as("put %s", c).isEqualTo(put);
            }
        }

        // #263's MD5 entity tags (kind 1) ride in the v5 precondition slots unchanged.
        CandyPrecondition md5 = CandyPrecondition.ifMatch(CandyPrecondition.ContentTag.md5(
                "5d41402abc4b2a76b9719d911017c592", 2));
        Message.CopyCandyRequest md5Copy = new Message.CopyCandyRequest("box", "k", "k", null,
                null, List.of(), md5, md5, replacement);
        assertThat(codec.encode(md5Copy).payload()[0]).isEqualTo((byte) 5);
        assertThat(roundTrip(md5Copy)).isEqualTo(md5Copy);
        Message.ZeroCopyPutRequest md5Put = new Message.ZeroCopyPutRequest("box", "d", 1, "relay",
                null, List.of(), null, md5, replacement);
        assertThat(roundTrip(md5Put)).isEqualTo(md5Put);
        // The response to a replacing copy carries the preserved stored ETag in its trailing block.
        ObjectEtag etag = new ObjectEtag("5d41402abc4b2a76b9719d911017c592", 2);
        Message.HeadCandyResponse copied = new Message.HeadCandyResponse(3, "text/html",
                Map.of("a", "1"), 42, 1000L, 2, etag);
        assertThat(roundTrip(copied)).isEqualTo(copied);

        // An empty replacement (REPLACE with no Content-Type and no x-amz-meta-*) is still one.
        Message.CopyCandyRequest empty = (Message.CopyCandyRequest) roundTrip(
                new Message.CopyCandyRequest("box", "k", "k", null, null, List.of(), none, none,
                        new Message.MetadataReplacement(null, null)));
        assertThat(empty.replacement()).isEqualTo(new Message.MetadataReplacement(null, Map.of()));

        // Replacement-free requests stay byte-identical to the pre-replacement v1 encoding.
        assertThat(codec.encode(new Message.CopyCandyRequest("box", "a", "b", "t")).payload())
                .isEqualTo(new BinaryWriter(16).writeByte(1).writeString("box").writeString("a")
                        .writeString("b").writeBoolean(true).writeString("t").writeBoolean(false)
                        .writeVarInt(0).toByteArray());
    }

    @Test
    void metadataReplaceVersionIsRejectedForOtherOpcodes() {
        // A v4 body is only defined for COPY_CANDY / ZERO_COPY_PUT; anywhere else it fails closed,
        // which is also what a node predating replacement does for every opcode.
        byte[] payload = codec.encode(new Message.DeleteCandyRequest("box", "k")).payload().clone();
        payload[0] = 4;
        assertThatThrownBy(() -> codec.decode(new Frame(Opcode.DELETE_CANDY, payload)))
                .isInstanceOf(ProtocolException.class)
                .hasMessageContaining("Unsupported message body version: 4");
    }

    private static final ObjectHeaders HEADERS = new ObjectHeaders(Map.of(
            ObjectHeaders.CACHE_CONTROL, "no-cache",
            ObjectHeaders.CONTENT_DISPOSITION, "attachment; filename=\"a b.txt\""));

    @Test
    void objectHeadersRideInBodyV5OnlyWhenPresent() {
        CandyPrecondition none = CandyPrecondition.NONE;
        CandyPrecondition absent = CandyPrecondition.MUST_NOT_EXIST;
        for (CandyPrecondition condition : List.of(none, absent)) {
            Message.PutCandyRequest put = new Message.PutCandyRequest("box", "k", "text/plain",
                    Map.of("a", "1"), "t", "x".getBytes(), "User:alice", List.of(), condition,
                    HEADERS);
            assertThat(codec.encode(put).payload()[0]).as("put %s", condition).isEqualTo((byte) 5);
            assertThat(roundTrip(put)).as("put %s", condition).usingRecursiveComparison()
                    .isEqualTo(put);
            // Without headers the put keeps its earlier version (and bytes).
            Message.PutCandyRequest plain = new Message.PutCandyRequest("box", "k", "text/plain",
                    Map.of("a", "1"), "t", "x".getBytes(), "User:alice", List.of(), condition);
            assertThat(codec.encode(plain).payload()[0]).as("plain put %s", condition)
                    .isEqualTo((byte) (condition.isNone() ? 1 : 3));
            assertThat(roundTrip(plain)).as("plain put %s", condition).usingRecursiveComparison()
                    .isEqualTo(plain);
        }

        Message.CreateMultipartUploadRequest create = new Message.CreateMultipartUploadRequest(
                "box", "k", "text/plain", Map.of("a", "1"), HEADERS);
        assertThat(codec.encode(create).payload()[0]).isEqualTo((byte) 5);
        assertThat(roundTrip(create)).isEqualTo(create);
        Message.CreateMultipartUploadRequest plainCreate = new Message.CreateMultipartUploadRequest(
                "box", "k", null, Map.of());
        assertThat(codec.encode(plainCreate).payload()[0]).isEqualTo((byte) 1);
        assertThat(roundTrip(plainCreate)).isEqualTo(plainCreate);

        var replacement = new Message.MetadataReplacement("text/html", Map.of("b", "2"), HEADERS);
        Message.CopyCandyRequest copy = new Message.CopyCandyRequest("box", "k", "k", null, null,
                List.of(), none, none, replacement);
        assertThat(roundTrip(copy)).isEqualTo(copy);
        Message.ZeroCopyPutRequest relayed = new Message.ZeroCopyPutRequest("box", "d", 1, "relay",
                null, List.of(), null, absent, replacement);
        assertThat(roundTrip(relayed)).isEqualTo(relayed);

        Message.HeadCandyResponse head = new Message.HeadCandyResponse(3, "text/html", Map.of(),
                42, 1000L, 1, null, HEADERS);
        assertThat(roundTrip(head)).isEqualTo(head);
    }

    private static final ObjectTags TAGS = new ObjectTags(Map.of("project", "candy", "e", ""));

    @Test
    void objectTagsRideInBodyV6OnlyWhenPresentOrReplaced() {
        CandyPrecondition none = CandyPrecondition.NONE;
        for (ObjectHeaders headers : List.of(ObjectHeaders.EMPTY, HEADERS)) {
            Message.PutCandyRequest put = new Message.PutCandyRequest("box", "k", "text/plain",
                    Map.of("a", "1"), "t", "x".getBytes(), "User:alice", List.of(), none, headers,
                    TAGS);
            assertThat(codec.encode(put).payload()[0]).isEqualTo((byte) 6);
            assertThat(roundTrip(put)).usingRecursiveComparison().isEqualTo(put);
            Message.CreateMultipartUploadRequest create = new Message.CreateMultipartUploadRequest(
                    "box", "k", null, Map.of(), headers, TAGS);
            assertThat(codec.encode(create).payload()[0]).isEqualTo((byte) 6);
            assertThat(roundTrip(create)).isEqualTo(create);
        }
        // Without tags nothing changes: a put with headers stays v5.
        Message.PutCandyRequest untagged = new Message.PutCandyRequest("box", "k", null, Map.of(),
                null, new byte[0], null, List.of(), none, HEADERS, ObjectTags.EMPTY);
        assertThat(codec.encode(untagged).payload()[0]).isEqualTo((byte) 5);

        // A copy replacing the tags is v6 with or without a metadata replacement (and even with
        // an empty tag set, which clears them); one keeping them keeps its earlier version.
        var replacement = new Message.MetadataReplacement("text/html", Map.of("b", "2"), HEADERS);
        for (Message.MetadataReplacement r : java.util.Arrays.asList(null, replacement)) {
            for (ObjectTags tags : List.of(TAGS, ObjectTags.EMPTY)) {
                Message.CopyCandyRequest copy = new Message.CopyCandyRequest("box", "k", "d", null,
                        null, List.of(), none, CandyPrecondition.MUST_NOT_EXIST, r, tags);
                assertThat(codec.encode(copy).payload()[0]).isEqualTo((byte) 6);
                assertThat(roundTrip(copy)).isEqualTo(copy);
                Message.ZeroCopyPutRequest relayed = new Message.ZeroCopyPutRequest("box", "d", 1,
                        "relay", null, List.of(), null, none, r, tags);
                assertThat(codec.encode(relayed).payload()[0]).isEqualTo((byte) 6);
                assertThat(roundTrip(relayed)).isEqualTo(relayed);
            }
        }
        Message.CopyCandyRequest keeping = new Message.CopyCandyRequest("box", "k", "d", null,
                null, List.of(), none, none, replacement);
        assertThat(codec.encode(keeping).payload()[0]).isEqualTo((byte) 5);
        assertThat(((Message.CopyCandyRequest) roundTrip(keeping)).replacementTags()).isNull();

        // A streamed PUT's begin carries its tags in v6 too; without tags it stays v1.
        Message.StreamBeginRequest begin = Message.StreamBeginRequest.put("box", "k", null,
                Map.of(), HEADERS, TAGS, null, null, List.of(), none);
        assertThat(codec.encode(begin).payload()[0]).isEqualTo((byte) 6);
        assertThat(roundTrip(begin)).isEqualTo(begin);
        Message.StreamBeginRequest untaggedBegin = Message.StreamBeginRequest.put("box", "k",
                null, Map.of(), HEADERS, null, null, List.of(), none);
        assertThat(codec.encode(untaggedBegin).payload()[0]).isEqualTo((byte) 1);
        assertThat(roundTrip(untaggedBegin)).isEqualTo(untaggedBegin);

        Message.SetCandyTagsRequest set = new Message.SetCandyTagsRequest("box", "k", TAGS);
        assertThat(codec.encode(set).payload()[0]).isEqualTo((byte) 1);
        assertThat(roundTrip(set)).isEqualTo(set);
        Message.HeadCandyResponse head = new Message.HeadCandyResponse(3, "text/html", Map.of(),
                42, 1000L, 1, null, HEADERS, TAGS);
        assertThat(roundTrip(head)).isEqualTo(head);
        // A HEAD from a node that predates tags (no trailing tag count) decodes as untagged.
        Frame full = codec.encode(new Message.HeadCandyResponse(3, null, Map.of(), 42, 1000L, 1,
                null, HEADERS));
        Message.HeadCandyResponse older = (Message.HeadCandyResponse) codec.decode(withoutLastBytes(
                full, 1));
        assertThat(older.headers()).isEqualTo(HEADERS);
        assertThat(older.tags().isEmpty()).isTrue();
    }

    @Test
    void objectTagsVersionIsRejectedForOtherOpcodes() {
        for (Message request : List.of(new Message.DeleteCandyRequest("box", "k"),
                new Message.SetCandyAclRequest("box", "k", null, List.of()),
                new Message.RenameCandyRequest("box", "a", "b", null))) {
            byte[] payload = codec.encode(request).payload().clone();
            payload[0] = 6;
            assertThatThrownBy(() -> codec.decode(new Frame(request.opcode(), payload)))
                    .isInstanceOf(ProtocolException.class)
                    .hasMessageContaining("Unsupported message body version: 6");
        }
    }

    @Test
    void aV4ReplacingCopyFromAnOlderGatewayDecodesAsClearingTheHeaders() {
        // A v4 body is the v5 one without the trailing header count (0 here).
        for (Message request : List.of(
                new Message.CopyCandyRequest("box", "k", "k", null, null, List.of(),
                        CandyPrecondition.NONE, CandyPrecondition.NONE,
                        new Message.MetadataReplacement("text/html", Map.of("b", "2"))),
                new Message.ZeroCopyPutRequest("box", "d", 1, "relay", null, List.of(), null,
                        CandyPrecondition.NONE,
                        new Message.MetadataReplacement("text/html", Map.of("b", "2"))))) {
            Frame v5 = codec.encode(request);
            byte[] v4 = java.util.Arrays.copyOf(v5.payload(), v5.payload().length - 1);
            assertThat(v5.payload()[v5.payload().length - 1]).isZero();
            v4[0] = 4;
            assertThat(codec.decode(new Frame(v5.opcode(), v4))).isEqualTo(request);
        }
    }

    @Test
    void objectHeadersVersionIsRejectedForOtherOpcodes() {
        byte[] payload = codec.encode(new Message.DeleteCandyRequest("box", "k")).payload().clone();
        payload[0] = 5;
        assertThatThrownBy(() -> codec.decode(new Frame(Opcode.DELETE_CANDY, payload)))
                .isInstanceOf(ProtocolException.class)
                .hasMessageContaining("Unsupported message body version: 5");
        // A malformed header block (an upper-case name) is a protocol error, not a crash.
        Frame put = codec.encode(new Message.PutCandyRequest("box", "k", null, Map.of(), null,
                new byte[0], null, List.of(), CandyPrecondition.NONE,
                new ObjectHeaders(Map.of("expires", "x"))));
        byte[] upper = put.payload().clone();
        upper[upper.length - 1 - 1 - 7] = 'E'; // [len 7]"expires"[len 1]"x"
        assertThatThrownBy(() -> codec.decode(new Frame(put.opcode(), upper)))
                .isInstanceOf(ProtocolException.class);
    }

    @Test
    void copyRenameAndDeleteRangeRequestsRoundTrip() {
        Message.CopyCandyRequest copy = (Message.CopyCandyRequest) roundTrip(
                new Message.CopyCandyRequest("box", "src", "dst", "idem"));
        assertThat(copy.srcKey()).isEqualTo("src");
        assertThat(copy.dstKey()).isEqualTo("dst");
        assertThat(copy.idempotencyToken()).isEqualTo("idem");

        Message.RenameCandyRequest rename = (Message.RenameCandyRequest) roundTrip(
                new Message.RenameCandyRequest("box", "a", "b", null));
        assertThat(rename.dstKey()).isEqualTo("b");
        assertThat(rename.idempotencyToken()).isNull();

        Message.DeleteRangeRequest byPrefix = (Message.DeleteRangeRequest) roundTrip(
                new Message.DeleteRangeRequest("box", 3, "logs/", null, null));
        assertThat(byPrefix.partition()).isEqualTo(3);
        assertThat(byPrefix.prefix()).isEqualTo("logs/");
        assertThat(byPrefix.startKey()).isNull();

        Message.DeleteRangeRequest byWindow = (Message.DeleteRangeRequest) roundTrip(
                new Message.DeleteRangeRequest("box", 1, null, "b", "e"));
        assertThat(byWindow.prefix()).isNull();
        assertThat(byWindow.startKey()).isEqualTo("b");
        assertThat(byWindow.endKey()).isEqualTo("e");
    }

    @Test
    void crossPartitionZeroCopyMessagesRoundTrip() {
        me.predatorray.candybox.common.Hlc hlc = new me.predatorray.candybox.common.Hlc(999, 5, 7);

        Message.GetCandyLocatorRequest gl = (Message.GetCandyLocatorRequest) roundTrip(
                new Message.GetCandyLocatorRequest("box", "src"));
        assertThat(gl.key()).isEqualTo("src");

        Message.PrepareRenameRequest pr = (Message.PrepareRenameRequest) roundTrip(
                new Message.PrepareRenameRequest("box", "src", "dst", 3, "tok-1"));
        assertThat(pr.dstPartition()).isEqualTo(3);
        assertThat(pr.renameToken()).isEqualTo("tok-1");

        Message.CandyLocatorResponse loc = (Message.CandyLocatorResponse) roundTrip(
                new Message.CandyLocatorResponse("relay-1", hlc));
        assertThat(loc.relayToken()).isEqualTo("relay-1");
        assertThat(loc.hlc()).isEqualTo(hlc);

        Message.ZeroCopyPutRequest zp = (Message.ZeroCopyPutRequest) roundTrip(
                new Message.ZeroCopyPutRequest("box", "dst", 2, "relay-1", "User:alice",
                        List.of("User:bob:READ"), "idem"));
        assertThat(zp.srcPartition()).isEqualTo(2);
        assertThat(zp.relayToken()).isEqualTo("relay-1");
        assertThat(zp.owner()).isEqualTo("User:alice");
        assertThat(zp.grants()).containsExactly("User:bob:READ");
        assertThat(zp.idempotencyToken()).isEqualTo("idem");

        Message.ZeroCopyPutRequest bare = (Message.ZeroCopyPutRequest) roundTrip(
                new Message.ZeroCopyPutRequest("box", "dst", 0, "relay-2", null, List.of(), null));
        assertThat(bare.owner()).isNull();
        assertThat(bare.idempotencyToken()).isNull();

        Message.CompleteRenameRequest cr = (Message.CompleteRenameRequest) roundTrip(
                new Message.CompleteRenameRequest("box", "src", 2, "tok-1", hlc));
        assertThat(cr.srcKey()).isEqualTo("src");
        assertThat(cr.srcHlc()).isEqualTo(hlc);
    }

    @Test
    void listCandiesRequestRoundTripsRangeAndDirection() {
        Message.ListCandiesRequest req = new Message.ListCandiesRequest("box", 2, "p/", "p/cursor", 50,
                "p/a", "p/z", true);
        Message.ListCandiesRequest out = (Message.ListCandiesRequest) roundTrip(req);
        assertThat(out.partition()).isEqualTo(2);
        assertThat(out.startKey()).isEqualTo("p/a");
        assertThat(out.endKey()).isEqualTo("p/z");
        assertThat(out.reverse()).isTrue();
        assertThat(out.startAfter()).isEqualTo("p/cursor");
        assertThat(out.delimiter()).isNull();
    }

    @Test
    void listCandiesRequestRoundTripsDelimiter() {
        Message.ListCandiesRequest req = new Message.ListCandiesRequest("box", 0, "p/", null, 10,
                null, null, false, "/");
        assertThat(((Message.ListCandiesRequest) roundTrip(req)).delimiter()).isEqualTo("/");
    }

    @Test
    void responsesRoundTrip() {
        assertThat(roundTrip(new Message.OkResponse())).isInstanceOf(Message.OkResponse.class);
        assertThat(roundTrip(new Message.NotFoundResponse())).isInstanceOf(Message.NotFoundResponse.class);

        Message.BusyResponse busy = (Message.BusyResponse) roundTrip(new Message.BusyResponse(250));
        assertThat(busy.retryAfterMillis()).isEqualTo(250);

        Message.UnavailableResponse unavailable =
                (Message.UnavailableResponse) roundTrip(new Message.UnavailableResponse(150));
        assertThat(unavailable.retryAfterMillis()).isEqualTo(150);

        Message.ErrorResponse err = (Message.ErrorResponse) roundTrip(
                new Message.ErrorResponse("ValidationException", "bad key"));
        assertThat(err.errorType()).isEqualTo("ValidationException");
        assertThat(err.message()).isEqualTo("bad key");
    }

    @Test
    void listResponseRoundTrips() {
        Message.ListCandiesResponse resp = new Message.ListCandiesResponse(
                List.of(new Message.ListedCandy("a", 10, 100), new Message.ListedCandy("b", 20, 200)),
                "b");
        Message.ListCandiesResponse out = (Message.ListCandiesResponse) roundTrip(resp);
        assertThat(out.entries()).hasSize(2);
        assertThat(out.entries().get(1).key()).isEqualTo("b");
        assertThat(out.nextStartAfter()).isEqualTo("b");
        assertThat(out.commonPrefixes()).isEmpty();
    }

    @Test
    void listMessagesFromA01PeerWithoutTheTrailingFieldsStillDecode() {
        // A 0.1 body is the current one minus its last byte: a null delimiter / an empty prefix list.
        Message.ListCandiesRequest req = (Message.ListCandiesRequest) codec.decode(withoutLastByte(
                codec.encode(new Message.ListCandiesRequest("box", 1, "p/", "p/c", 10, null, null,
                        true))));
        assertThat(req.reverse()).isTrue();
        assertThat(req.delimiter()).isNull();

        // ...and a 0.1 list response also lacks the per-row content tags (count + crc + parts).
        Message.ListCandiesResponse resp = (Message.ListCandiesResponse) codec.decode(withoutLastBytes(
                codec.encode(new Message.ListCandiesResponse(
                        List.of(new Message.ListedCandy("a", 1, 1, 7, 1)), "a")), 1 + 6 + 2));
        assertThat(resp.entries()).hasSize(1);
        assertThat(resp.nextStartAfter()).isEqualTo("a");
        assertThat(resp.commonPrefixes()).isEmpty();
        assertThat(resp.entries().get(0).partCount()).isZero();
    }

    @Test
    void contentTagsFromAPeerThatPredatesThemDecodeAsUnknownOrSinglePart() {
        // A list response with common prefixes but no trailing tag block: rows carry no tag.
        Message.ListCandiesResponse list = (Message.ListCandiesResponse) codec.decode(withoutLastBytes(
                codec.encode(new Message.ListCandiesResponse(
                        List.of(new Message.ListedCandy("a", 1, 1, 7, 3)), null, List.of("p/"))), 6 + 2));
        assertThat(list.commonPrefixes()).containsExactly("p/");
        assertThat(list.entries().get(0)).isEqualTo(new Message.ListedCandy("a", 1, 1));

        // A HEAD response without the trailing part count (nor the later ETag, headers and
        // tags) decodes as a single-part object.
        Message.HeadCandyResponse head = (Message.HeadCandyResponse) codec.decode(withoutLastBytes(
                codec.encode(new Message.HeadCandyResponse(5, null, Map.of(), 0x55, 9, 3)),
                1 + 1 + 1 + 1));
        assertThat(head.crc32c()).isEqualTo(0x55);
        assertThat(head.partCount()).isEqualTo(1);
    }

    @Test
    void listResponseRoundTripsPerRowContentTags() {
        Message.ListCandiesResponse resp = new Message.ListCandiesResponse(List.of(
                new Message.ListedCandy("a", 10, 100, 0xdeadbeef, 3),
                new Message.ListedCandy("b", 20, 200, 0x11, 1)), null, List.of("c/"));
        Message.ListCandiesResponse out = (Message.ListCandiesResponse) roundTrip(resp);
        assertThat(out.entries()).isEqualTo(resp.entries());
        assertThat(out.commonPrefixes()).containsExactly("c/");
    }

    @Test
    void listResponseWithMismatchedTagCountIsRejected() {
        Frame frame = codec.encode(new Message.ListCandiesResponse(
                List.of(new Message.ListedCandy("a", 1, 1, 7, 1)), null));
        byte[] payload = frame.payload().clone();
        payload[payload.length - 8] = 2; // the tag block's row count (before the 2-byte ETag block)
        assertThatThrownBy(() -> codec.decode(new Frame(frame.opcode(), payload)))
                .isInstanceOf(ProtocolException.class);
    }

    private static final ObjectEtag SINGLE = new ObjectEtag("0123456789abcdef0123456789abcdef", 0);
    private static final ObjectEtag MULTI = new ObjectEtag("fedcba9876543210fedcba9876543210", 1);
    private static final String PART_MD5 = "00112233445566778899aabbccddeeff";

    @Test
    void storedEtagsAndPartMd5sRoundTrip() {
        Message.HeadCandyResponse head = new Message.HeadCandyResponse(5, "t", Map.of(), 0x55, 9, 1,
                MULTI);
        assertThat(roundTrip(head)).isEqualTo(head);

        Message.ListCandiesResponse list = new Message.ListCandiesResponse(List.of(
                new Message.ListedCandy("a", 10, 100, 0xdeadbeef, 1, SINGLE),
                new Message.ListedCandy("b", 20, 200, 0x11, 1)), null, List.of("c/"));
        assertThat(((Message.ListCandiesResponse) roundTrip(list)).entries())
                .isEqualTo(list.entries());

        Message.UploadPartResponse part = new Message.UploadPartResponse(7, 5, PART_MD5);
        assertThat(roundTrip(part)).isEqualTo(part);

        Message.ListPartsResponse parts = new Message.ListPartsResponse(List.of(
                new Message.UploadedPart(1, 5, 7, PART_MD5), new Message.UploadedPart(2, 3, 8)), 0);
        assertThat(roundTrip(parts)).isEqualTo(parts);

        Message.CompleteMultipartUploadRequest complete = new Message.CompleteMultipartUploadRequest(
                "box", "key", "u", List.of(new Message.CompletedPart(1, 7, PART_MD5, 0xcafe),
                        new Message.CompletedPart(2, 8)), "tok", "User:alice", List.of("g"));
        assertThat(roundTrip(complete)).isEqualTo(complete);
    }

    @Test
    void etagFieldsFromAPeerThatPredatesThemDecodeAsAbsent() {
        // Each older body is the current one without its trailing ETag / MD5 bytes (and, for
        // HEAD, the object-header and tag counts after them).
        Message.HeadCandyResponse head = (Message.HeadCandyResponse) codec.decode(withoutLastBytes(
                codec.encode(new Message.HeadCandyResponse(5, null, Map.of(), 0x55, 9, 2, MULTI)),
                1 + 1 + 16 + 1 + 1 + 1));
        assertThat(head.partCount()).isEqualTo(2);
        assertThat(head.etag()).isNull();

        Message.ListCandiesResponse list = (Message.ListCandiesResponse) codec.decode(withoutLastBytes(
                codec.encode(new Message.ListCandiesResponse(
                        List.of(new Message.ListedCandy("a", 1, 1, 7, 3, SINGLE)), null)),
                1 + 1 + 1 + 16 + 1));
        assertThat(list.entries().get(0)).isEqualTo(new Message.ListedCandy("a", 1, 1, 7, 3));

        Message.UploadPartResponse part = (Message.UploadPartResponse) codec.decode(withoutLastBytes(
                codec.encode(new Message.UploadPartResponse(7, 5, PART_MD5)), 1 + 1 + 16));
        assertThat(part).isEqualTo(new Message.UploadPartResponse(7, 5));

        Message.ListPartsResponse parts = (Message.ListPartsResponse) codec.decode(withoutLastBytes(
                codec.encode(new Message.ListPartsResponse(
                        List.of(new Message.UploadedPart(1, 5, 7, PART_MD5)), 0)), 1 + 1 + 1 + 16));
        assertThat(parts.parts()).containsExactly(new Message.UploadedPart(1, 5, 7));

        Message.CompleteMultipartUploadRequest complete =
                (Message.CompleteMultipartUploadRequest) codec.decode(withoutLastBytes(
                        codec.encode(new Message.CompleteMultipartUploadRequest("box", "key", "u",
                                List.of(new Message.CompletedPart(1, 7, PART_MD5)), null)),
                        1 + 1 + 1 + 16 + 1));
        assertThat(complete.parts()).containsExactly(new Message.CompletedPart(1, 7));
    }

    @Test
    void mismatchedOrMalformedEtagBlocksAreRejected() {
        Frame parts = codec.encode(new Message.ListPartsResponse(
                List.of(new Message.UploadedPart(1, 5, 7)), 0));
        byte[] payload = parts.payload().clone();
        payload[payload.length - 2] = 3; // the MD5 block's row count
        assertThatThrownBy(() -> codec.decode(new Frame(parts.opcode(), payload)))
                .isInstanceOf(ProtocolException.class);

        // A multipart ETag must name the reported part count.
        Frame skewed = codec.encode(new Message.HeadCandyResponse(5, null, Map.of(), 1, 9, 2, MULTI));
        assertThatThrownBy(() -> codec.decode(skewed)).isInstanceOf(ProtocolException.class);

        Frame head = codec.encode(new Message.HeadCandyResponse(5, null, Map.of(), 1, 9, 1, SINGLE));
        byte[] shortDigest = head.payload().clone();
        // the digest's length prefix, before the multipart count and the header and tag counts
        shortDigest[shortDigest.length - 1 - 1 - 1 - 16 - 1] = 15;
        assertThatThrownBy(() -> codec.decode(new Frame(head.opcode(), shortDigest)))
                .isInstanceOf(ProtocolException.class);
    }

    private static Frame withoutLastByte(Frame frame) {
        return withoutLastBytes(frame, 1);
    }

    private static Frame withoutLastBytes(Frame frame, int n) {
        return new Frame(frame.opcode(),
                java.util.Arrays.copyOf(frame.payload(), frame.payload().length - n));
    }

    @Test
    void listResponseRoundTripsCommonPrefixes() {
        Message.ListCandiesResponse resp = new Message.ListCandiesResponse(
                List.of(new Message.ListedCandy("c", 1, 1)), "d/", List.of("a/", "d/"));
        Message.ListCandiesResponse out = (Message.ListCandiesResponse) roundTrip(resp);
        assertThat(out.commonPrefixes()).containsExactly("a/", "d/");
        assertThat(out.nextStartAfter()).isEqualTo("d/");
    }

    @Test
    void headCandyResponseRoundTrips() {
        Message.HeadCandyResponse resp = new Message.HeadCandyResponse(1234, "image/png",
                Map.of("k", "v"), 0x55, 9000);
        Message.HeadCandyResponse out = (Message.HeadCandyResponse) roundTrip(resp);
        assertThat(out.contentLength()).isEqualTo(1234);
        assertThat(out.contentType()).isEqualTo("image/png");
        assertThat(out.userMetadata()).containsEntry("k", "v");
        assertThat(out.crc32c()).isEqualTo(0x55);
        assertThat(out.createdAtMillis()).isEqualTo(9000);
        assertThat(out.partCount()).isEqualTo(1);
        assertThat(((Message.HeadCandyResponse) roundTrip(new Message.HeadCandyResponse(1, null,
                Map.of(), 0x55, 9, 10_000))).partCount()).isEqualTo(10_000);
    }

    @Test
    void rangeGetCandyRequestRoundTrips() {
        Message.RangeGetCandyRequest req = new Message.RangeGetCandyRequest("box", "k", 6, 9);
        Message.RangeGetCandyRequest out = (Message.RangeGetCandyRequest) roundTrip(req);
        assertThat(out.firstByte()).isEqualTo(6);
        assertThat(out.lastByte()).isEqualTo(9);

        Message.RangeGetCandyRequest suffix = (Message.RangeGetCandyRequest) roundTrip(
                new Message.RangeGetCandyRequest("box", "k", -1, 3));
        assertThat(suffix.firstByte()).isEqualTo(-1);
        assertThat(suffix.lastByte()).isEqualTo(3);
    }

    @Test
    void candyDataResponseCarriesTotalLength() {
        Message.CandyDataResponse resp = new Message.CandyDataResponse(4, 14, "text/plain",
                Map.of(), 0x99, "cand".getBytes());
        Message.CandyDataResponse out = (Message.CandyDataResponse) roundTrip(resp);
        assertThat(out.contentLength()).isEqualTo(4);
        assertThat(out.totalLength()).isEqualTo(14);
        assertThat(new String(out.data())).isEqualTo("cand");
    }

    @Test
    void movedResponseRoundTrips() {
        Message.MovedResponse out = (Message.MovedResponse) roundTrip(new Message.MovedResponse(7));
        assertThat(out.ownerNodeId()).isEqualTo(7);
    }

    @Test
    void boxInfoRequestAndResponseRoundTrip() {
        Message.BoxInfoRequest req = (Message.BoxInfoRequest) roundTrip(
                new Message.BoxInfoRequest("my-box"));
        assertThat(req.box()).isEqualTo("my-box");
        assertThat(req.opcode()).isEqualTo(Opcode.BOX_INFO);

        Message.BoxInfoResponse resp = (Message.BoxInfoResponse) roundTrip(
                new Message.BoxInfoResponse(8));
        assertThat(resp.partitionCount()).isEqualTo(8);
        assertThat(resp.opcode()).isEqualTo(Opcode.RESPONSE_BOX_INFO);
    }

    @Test
    void listBoxesResponseRoundTrips() {
        Message.ListBoxesResponse out = (Message.ListBoxesResponse) roundTrip(
                new Message.ListBoxesResponse(List.of("alpha", "beta")));
        assertThat(out.boxes()).containsExactly("alpha", "beta");
    }

    @Test
    void boxRequestsRoundTrip() {
        Message.CreateBoxRequest create = (Message.CreateBoxRequest) roundTrip(
                new Message.CreateBoxRequest("my-box"));
        assertThat(create.box()).isEqualTo("my-box");
        assertThat(create.partitionCount()).isZero(); // convenience ctor = server default
        assertThat(create.opcode()).isEqualTo(Opcode.CREATE_BOX);

        Message.CreateBoxRequest partitioned = (Message.CreateBoxRequest) roundTrip(
                new Message.CreateBoxRequest("my-box", 16));
        assertThat(partitioned.partitionCount()).isEqualTo(16);

        Message.DeleteBoxRequest forced = (Message.DeleteBoxRequest) roundTrip(
                new Message.DeleteBoxRequest("my-box", true));
        assertThat(forced.box()).isEqualTo("my-box");
        assertThat(forced.force()).isTrue();

        Message.DeleteBoxRequest soft = (Message.DeleteBoxRequest) roundTrip(
                new Message.DeleteBoxRequest("my-box", false));
        assertThat(soft.force()).isFalse();

        assertThat(roundTrip(new Message.ListBoxesRequest())).isInstanceOf(Message.ListBoxesRequest.class);

        Message.HeadBoxRequest head = (Message.HeadBoxRequest) roundTrip(
                new Message.HeadBoxRequest("my-box"));
        assertThat(head.box()).isEqualTo("my-box");
    }

    @Test
    void candyKeyRequestsRoundTrip() {
        Message.GetCandyRequest get = (Message.GetCandyRequest) roundTrip(
                new Message.GetCandyRequest("box", "k/1"));
        assertThat(get.box()).isEqualTo("box");
        assertThat(get.key()).isEqualTo("k/1");

        Message.HeadCandyRequest headCandy = (Message.HeadCandyRequest) roundTrip(
                new Message.HeadCandyRequest("box", "k/2"));
        assertThat(headCandy.key()).isEqualTo("k/2");

        Message.DeleteCandyRequest delete = (Message.DeleteCandyRequest) roundTrip(
                new Message.DeleteCandyRequest("box", "k/3"));
        assertThat(delete.key()).isEqualTo("k/3");
    }

    @Test
    void candyDataResponseRoundTrips() {
        Message.CandyDataResponse resp = new Message.CandyDataResponse(
                7, "application/octet-stream", Map.of("x", "y"), 0xABCD, "candy".getBytes());
        Message.CandyDataResponse out = (Message.CandyDataResponse) roundTrip(resp);
        assertThat(out.contentLength()).isEqualTo(7);
        assertThat(out.contentType()).isEqualTo("application/octet-stream");
        assertThat(out.userMetadata()).containsEntry("x", "y");
        assertThat(out.crc32c()).isEqualTo(0xABCD);
        assertThat(new String(out.data())).isEqualTo("candy");
    }

    @Test
    void candyDataResponseHandlesNullContentTypeAndEmptyBody() {
        Message.CandyDataResponse resp = new Message.CandyDataResponse(
                0, null, Map.of(), 0, new byte[0]);
        Message.CandyDataResponse out = (Message.CandyDataResponse) roundTrip(resp);
        assertThat(out.contentType()).isNull();
        assertThat(out.userMetadata()).isEmpty();
        assertThat(out.data()).isEmpty();
    }

    @Test
    void plainListCandiesRequestConstructorRoundTrips() {
        Message.ListCandiesRequest req = new Message.ListCandiesRequest("box", 0, "p/", "p/x", 25);
        Message.ListCandiesRequest out = (Message.ListCandiesRequest) roundTrip(req);
        assertThat(out.prefix()).isEqualTo("p/");
        assertThat(out.startAfter()).isEqualTo("p/x");
        assertThat(out.maxKeys()).isEqualTo(25);
        assertThat(out.startKey()).isNull();
        assertThat(out.endKey()).isNull();
        assertThat(out.reverse()).isFalse();
    }

    @Test
    void multipartCreateAndUploadRequestsRoundTrip() {
        Message.CreateMultipartUploadRequest create =
                (Message.CreateMultipartUploadRequest) roundTrip(new Message.CreateMultipartUploadRequest(
                        "box", "big", "text/plain", Map.of("k", "v")));
        assertThat(create.key()).isEqualTo("big");
        assertThat(create.contentType()).isEqualTo("text/plain");
        assertThat(create.userMetadata()).containsEntry("k", "v");
        assertThat(create.opcode()).isEqualTo(Opcode.CREATE_MULTIPART_UPLOAD);

        // Null content-type should survive the round trip.
        Message.CreateMultipartUploadRequest noType =
                (Message.CreateMultipartUploadRequest) roundTrip(new Message.CreateMultipartUploadRequest(
                        "box", "big", null, Map.of()));
        assertThat(noType.contentType()).isNull();
        assertThat(noType.userMetadata()).isEmpty();

        Message.UploadPartRequest part = (Message.UploadPartRequest) roundTrip(
                new Message.UploadPartRequest("box", "big", "upload-1", 3, "chunk".getBytes()));
        assertThat(part.uploadId()).isEqualTo("upload-1");
        assertThat(part.partNumber()).isEqualTo(3);
        assertThat(new String(part.data())).isEqualTo("chunk");

        Message.AbortMultipartUploadRequest abort = (Message.AbortMultipartUploadRequest) roundTrip(
                new Message.AbortMultipartUploadRequest("box", "big", "upload-1"));
        assertThat(abort.uploadId()).isEqualTo("upload-1");
    }

    @Test
    void completeMultipartUploadRequestRoundTripsPartList() {
        Message.CompleteMultipartUploadRequest req = new Message.CompleteMultipartUploadRequest(
                "box", "big", "upload-7",
                List.of(new Message.CompletedPart(1, 0x11), new Message.CompletedPart(2, 0x22)),
                "idem-9");
        Message.CompleteMultipartUploadRequest out =
                (Message.CompleteMultipartUploadRequest) roundTrip(req);
        assertThat(out.uploadId()).isEqualTo("upload-7");
        assertThat(out.idempotencyToken()).isEqualTo("idem-9");
        assertThat(out.parts()).hasSize(2);
        assertThat(out.parts().get(1).partNumber()).isEqualTo(2);
        assertThat(out.parts().get(1).crc32c()).isEqualTo(0x22);

        // Null idempotency token and empty part list also round-trip.
        Message.CompleteMultipartUploadRequest empty =
                (Message.CompleteMultipartUploadRequest) roundTrip(new Message.CompleteMultipartUploadRequest(
                        "box", "big", "upload-7", List.of(), null));
        assertThat(empty.parts()).isEmpty();
        assertThat(empty.idempotencyToken()).isNull();
    }

    @Test
    void uploadPartCopyRequestRoundTripsRangeBounds() {
        Message.UploadPartCopyRequest copy = (Message.UploadPartCopyRequest) roundTrip(
                new Message.UploadPartCopyRequest("box", "dst", "upload-2", 4, "src", 10, 99));
        assertThat(copy.srcKey()).isEqualTo("src");
        assertThat(copy.partNumber()).isEqualTo(4);
        assertThat(copy.firstByte()).isEqualTo(10);
        assertThat(copy.lastByte()).isEqualTo(99);

        // Open-ended copy (whole source) encoded as (-1, -1).
        Message.UploadPartCopyRequest whole = (Message.UploadPartCopyRequest) roundTrip(
                new Message.UploadPartCopyRequest("box", "dst", "upload-2", 1, "src", -1, -1));
        assertThat(whole.firstByte()).isEqualTo(-1);
        assertThat(whole.lastByte()).isEqualTo(-1);
    }

    @Test
    void multipartListingRequestsRoundTrip() {
        Message.ListMultipartUploadsRequest uploads =
                (Message.ListMultipartUploadsRequest) roundTrip(new Message.ListMultipartUploadsRequest(
                        "box", 4, "p/", "key-m", "upload-m", 200));
        assertThat(uploads.partition()).isEqualTo(4);
        assertThat(uploads.prefix()).isEqualTo("p/");
        assertThat(uploads.keyMarker()).isEqualTo("key-m");
        assertThat(uploads.uploadIdMarker()).isEqualTo("upload-m");
        assertThat(uploads.maxUploads()).isEqualTo(200);

        Message.ListPartsRequest parts = (Message.ListPartsRequest) roundTrip(
                new Message.ListPartsRequest("box", "big", "upload-3", 5, 100));
        assertThat(parts.uploadId()).isEqualTo("upload-3");
        assertThat(parts.partNumberMarker()).isEqualTo(5);
        assertThat(parts.maxParts()).isEqualTo(100);
    }

    @Test
    void multipartResponsesRoundTrip() {
        Message.CreateMultipartUploadResponse created =
                (Message.CreateMultipartUploadResponse) roundTrip(
                        new Message.CreateMultipartUploadResponse("upload-42"));
        assertThat(created.uploadId()).isEqualTo("upload-42");

        Message.UploadPartResponse part = (Message.UploadPartResponse) roundTrip(
                new Message.UploadPartResponse(0xDEAD, 4096));
        assertThat(part.crc32c()).isEqualTo(0xDEAD);
        assertThat(part.partLength()).isEqualTo(4096);

        Message.ListMultipartUploadsResponse uploads =
                (Message.ListMultipartUploadsResponse) roundTrip(new Message.ListMultipartUploadsResponse(
                        List.of(new Message.InProgressUpload("u1", "a", 100),
                                new Message.InProgressUpload("u2", "b", 200)),
                        "next-key", "next-upload"));
        assertThat(uploads.uploads()).hasSize(2);
        assertThat(uploads.uploads().get(0).uploadId()).isEqualTo("u1");
        assertThat(uploads.nextKeyMarker()).isEqualTo("next-key");
        assertThat(uploads.nextUploadIdMarker()).isEqualTo("next-upload");

        Message.ListPartsResponse parts = (Message.ListPartsResponse) roundTrip(
                new Message.ListPartsResponse(
                        List.of(new Message.UploadedPart(1, 1024, 0x01),
                                new Message.UploadedPart(2, 2048, 0x02)),
                        7));
        assertThat(parts.parts()).hasSize(2);
        assertThat(parts.parts().get(1).partNumber()).isEqualTo(2);
        assertThat(parts.parts().get(1).partLength()).isEqualTo(2048);
        assertThat(parts.nextPartNumberMarker()).isEqualTo(7);
    }

    @Test
    void saslMessagesRoundTrip() {
        Message.SaslHandshakeRequest handshake = (Message.SaslHandshakeRequest) roundTrip(
                new Message.SaslHandshakeRequest("SCRAM-SHA-256"));
        assertThat(handshake.mechanism()).isEqualTo("SCRAM-SHA-256");

        Message.SaslHandshakeResponse handshakeResponse =
                (Message.SaslHandshakeResponse) roundTrip(
                        new Message.SaslHandshakeResponse(false, List.of("PLAIN", "SCRAM-SHA-256")));
        assertThat(handshakeResponse.ok()).isFalse();
        assertThat(handshakeResponse.enabledMechanisms())
                .containsExactly("PLAIN", "SCRAM-SHA-256");

        byte[] token = {0, 1, 2, (byte) 0xFF};
        Message.SaslAuthenticateRequest authenticate = (Message.SaslAuthenticateRequest) roundTrip(
                new Message.SaslAuthenticateRequest(token));
        assertThat(authenticate.token()).isEqualTo(token);
        assertThat(((Message.SaslAuthenticateRequest) roundTrip(
                new Message.SaslAuthenticateRequest(null))).token()).isEmpty();

        Message.SaslAuthenticateResponse challenge = (Message.SaslAuthenticateResponse) roundTrip(
                new Message.SaslAuthenticateResponse(true, token));
        assertThat(challenge.complete()).isTrue();
        assertThat(challenge.challenge()).isEqualTo(token);

        Message.AuthFailedResponse failed = (Message.AuthFailedResponse) roundTrip(
                new Message.AuthFailedResponse("Authentication failed"));
        assertThat(failed.message()).isEqualTo("Authentication failed");
    }

    @Test
    void streamedUploadMessagesRoundTrip() {
        CandyPrecondition condition = new CandyPrecondition(null,
                CandyPrecondition.EntityTags.ANY, CandyPrecondition.NO_DATE,
                CandyPrecondition.NO_DATE);
        Message.StreamBeginRequest put = Message.StreamBeginRequest.put("b", "k/é", "text/plain",
                Map.of("m", "v"), "idem", "user:alice", List.of("*:READ"), condition);
        assertThat(roundTrip(put)).usingRecursiveComparison().isEqualTo(put);
        Message.StreamBeginRequest withHeaders = Message.StreamBeginRequest.put("b", "k", null,
                Map.of(), new me.predatorray.candybox.common.ObjectHeaders(
                        Map.of("cache-control", "no-cache", "content-language", "en")),
                null, null, List.of(), CandyPrecondition.NONE);
        assertThat(roundTrip(withHeaders)).usingRecursiveComparison().isEqualTo(withHeaders);
        Message.StreamBeginRequest part = Message.StreamBeginRequest.part("b", "k", "up-1", 7);
        Message.StreamBeginRequest decodedPart = (Message.StreamBeginRequest) roundTrip(part);
        assertThat(decodedPart.uploadId()).isEqualTo("up-1");
        assertThat(decodedPart.partNumber()).isEqualTo(7);
        assertThat(decodedPart.precondition().isNone()).isTrue();

        assertThat(roundTrip(new Message.StreamBeginResponse("s-1")))
                .isEqualTo(new Message.StreamBeginResponse("s-1"));
        Message.StreamAppendRequest append = (Message.StreamAppendRequest) roundTrip(
                new Message.StreamAppendRequest("b", "k", "s-1", 1L << 33, new byte[]{1, 2, 3}));
        assertThat(append.offset()).isEqualTo(1L << 33);
        assertThat(append.data()).containsExactly(1, 2, 3);
        assertThat(roundTrip(new Message.StreamCommitRequest("b", "k", "s-1", 5L << 30)))
                .isEqualTo(new Message.StreamCommitRequest("b", "k", "s-1", 5L << 30));
        assertThat(roundTrip(new Message.StreamAbortRequest("b", "k", "s-1")))
                .isEqualTo(new Message.StreamAbortRequest("b", "k", "s-1"));
    }
}
