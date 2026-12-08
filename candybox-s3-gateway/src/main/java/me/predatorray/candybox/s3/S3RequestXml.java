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

import java.io.ByteArrayInputStream;
import java.util.ArrayList;
import java.util.List;
import javax.xml.stream.XMLInputFactory;
import javax.xml.stream.XMLStreamConstants;
import javax.xml.stream.XMLStreamException;
import javax.xml.stream.XMLStreamReader;

/**
 * Parses the (untrusted) S3 request XML bodies the gateway accepts, using the JDK StAX reader rather
 * than ad-hoc string scanning. The factory is hardened against XXE and entity-expansion attacks by
 * disabling DTDs and external entities — mandatory since the body comes straight from the client.
 *
 * <p>Currently only {@code DeleteObjects} (a {@code POST ?delete} with a {@code <Delete>} body) has a
 * request payload.
 */
final class S3RequestXml {

    /** A {@code DeleteObjects} request: the keys to delete and whether the response should be quiet. */
    record DeleteRequest(List<DeleteObject> objects, boolean quiet) {
        /** The keys to delete, in request order. */
        List<String> keys() {
            return objects.stream().map(DeleteObject::key).toList();
        }
    }

    /**
     * One {@code <Part>} element of a {@code CompleteMultipartUpload} body; {@code checksumCrc32c}
     * is its optional base64 {@code <ChecksumCRC32C>}.
     */
    /** One {@code <Object>}: its key and optional {@code <ETag>} (an If-Match for that key). */
    record DeleteObject(String key, String etag) {
    }

    record CompletePart(int partNumber, String etag, String checksumCrc32c) {
    }

    /** A parsed {@code CompleteMultipartUpload} body: ordered list of {@code (partNumber, etag)}. */
    record CompleteMultipartUploadBody(List<CompletePart> parts) {
    }

    private static final XMLInputFactory INPUT_FACTORY = hardenedInputFactory();

    private S3RequestXml() {
    }

    private static XMLInputFactory hardenedInputFactory() {
        XMLInputFactory f = XMLInputFactory.newFactory();
        // Defend against XXE / "billion laughs": no DTDs, no external entity resolution.
        f.setProperty(XMLInputFactory.SUPPORT_DTD, false);
        f.setProperty(XMLInputFactory.IS_SUPPORTING_EXTERNAL_ENTITIES, false);
        return f;
    }

    /**
     * Parses a {@code <Delete>} body into the keys to delete (and the {@code <Quiet>} flag). Throws
     * {@link S3Exception} with {@link S3ErrorCode#MALFORMED_XML} if the body is not well-formed.
     */
    static DeleteRequest parseDelete(byte[] body) {
        List<DeleteObject> objects = new ArrayList<>();
        boolean quiet = false;
        XMLStreamReader reader = null;
        try {
            reader = INPUT_FACTORY.createXMLStreamReader(new ByteArrayInputStream(body));
            String key = null;
            String etag = null;
            while (reader.hasNext()) {
                int event = reader.next();
                if (event == XMLStreamConstants.END_ELEMENT
                        && "Object".equals(reader.getLocalName())) {
                    if (key != null) {
                        objects.add(new DeleteObject(key, etag));
                    }
                    key = null;
                    etag = null;
                    continue;
                }
                if (event != XMLStreamConstants.START_ELEMENT) {
                    continue;
                }
                switch (reader.getLocalName()) {
                    case "Key" -> {
                        if (key != null) {
                            objects.add(new DeleteObject(key, etag)); // keys without <Object>
                            etag = null;
                        }
                        key = reader.getElementText();
                    }
                    case "ETag" -> etag = reader.getElementText().trim();
                    case "Quiet" -> quiet = Boolean.parseBoolean(reader.getElementText().trim());
                    default -> { /* Delete, Object, and any unknown elements: descend/ignore. */ }
                }
            }
            if (key != null) {
                objects.add(new DeleteObject(key, etag)); // a <Key> outside any <Object>
            }
            return new DeleteRequest(objects, quiet);
        } catch (XMLStreamException e) {
            throw new S3Exception(S3ErrorCode.MALFORMED_XML, "Malformed DeleteObjects body", e);
        } finally {
            closeQuietly(reader);
        }
    }

    /**
     * Parses a {@code <CompleteMultipartUpload>} body. Returns a strictly-ordered list of parts;
     * order matters for the spec and the engine validates it again server-side.
     */
    static CompleteMultipartUploadBody parseCompleteMultipart(byte[] body) {
        List<CompletePart> parts = new ArrayList<>();
        XMLStreamReader reader = null;
        try {
            reader = INPUT_FACTORY.createXMLStreamReader(new ByteArrayInputStream(body));
            int currentPartNumber = -1;
            String currentEtag = null;
            String currentCrc32c = null;
            while (reader.hasNext()) {
                int event = reader.next();
                if (event == XMLStreamConstants.START_ELEMENT) {
                    switch (reader.getLocalName()) {
                        case "PartNumber" -> currentPartNumber =
                                Integer.parseInt(reader.getElementText().trim());
                        case "ETag" -> currentEtag = reader.getElementText().trim();
                        case "ChecksumCRC32C" -> currentCrc32c = reader.getElementText().trim();
                        default -> { /* descend; <Part>/<CompleteMultipartUpload> are containers. */ }
                    }
                } else if (event == XMLStreamConstants.END_ELEMENT
                        && "Part".equals(reader.getLocalName())) {
                    if (currentPartNumber < 0) {
                        throw new S3Exception(S3ErrorCode.MALFORMED_XML,
                                "<Part> missing PartNumber");
                    }
                    parts.add(new CompletePart(currentPartNumber, currentEtag, currentCrc32c));
                    currentPartNumber = -1;
                    currentEtag = null;
                    currentCrc32c = null;
                }
            }
            if (parts.isEmpty()) {
                throw new S3Exception(S3ErrorCode.MALFORMED_XML,
                        "CompleteMultipartUpload requires at least one <Part>");
            }
            return new CompleteMultipartUploadBody(parts);
        } catch (NumberFormatException e) {
            throw new S3Exception(S3ErrorCode.MALFORMED_XML, "Invalid PartNumber", e);
        } catch (XMLStreamException e) {
            throw new S3Exception(S3ErrorCode.MALFORMED_XML, "Malformed CompleteMultipartUpload body",
                    e);
        } finally {
            closeQuietly(reader);
        }
    }

    /** One parsed {@code <Tag>} of a PutObjectTagging body, in document order. */
    record TagEntry(String key, String value) {
    }

    /**
     * Parses a {@code <Tagging><TagSet><Tag><Key/><Value/></Tag>...</TagSet></Tagging>} body into
     * its tags, in document order (duplicates are kept, for the caller to reject). A {@code <Tag>}
     * without a {@code <Key>}, a body that is not well-formed or whose root is not {@code Tagging}
     * is {@link S3ErrorCode#MALFORMED_XML}. A missing {@code <Value>} is the empty value.
     */
    static List<TagEntry> parseTagging(byte[] body) {
        List<TagEntry> tags = new ArrayList<>();
        XMLStreamReader reader = null;
        try {
            reader = INPUT_FACTORY.createXMLStreamReader(new ByteArrayInputStream(body));
            boolean sawRoot = false;
            boolean inTag = false;
            String key = null;
            String value = null;
            while (reader.hasNext()) {
                int event = reader.next();
                if (event == XMLStreamConstants.START_ELEMENT) {
                    String name = reader.getLocalName();
                    if (!sawRoot) {
                        if (!"Tagging".equals(name)) {
                            throw new S3Exception(S3ErrorCode.MALFORMED_XML,
                                    "The root element must be Tagging");
                        }
                        sawRoot = true;
                        continue;
                    }
                    switch (name) {
                        case "Tag" -> {
                            inTag = true;
                            key = null;
                            value = null;
                        }
                        case "Key" -> {
                            if (inTag) {
                                key = reader.getElementText();
                            }
                        }
                        case "Value" -> {
                            if (inTag) {
                                value = reader.getElementText();
                            }
                        }
                        default -> { /* TagSet and unknown elements: descend/ignore. */ }
                    }
                } else if (event == XMLStreamConstants.END_ELEMENT
                        && "Tag".equals(reader.getLocalName())) {
                    if (key == null) {
                        throw new S3Exception(S3ErrorCode.MALFORMED_XML, "<Tag> missing Key");
                    }
                    tags.add(new TagEntry(key, value == null ? "" : value));
                    inTag = false;
                }
            }
            if (!sawRoot) {
                throw new S3Exception(S3ErrorCode.MALFORMED_XML, "Empty Tagging body");
            }
            return tags;
        } catch (XMLStreamException e) {
            throw new S3Exception(S3ErrorCode.MALFORMED_XML, "Malformed Tagging body", e);
        } finally {
            closeQuietly(reader);
        }
    }

    /** One parsed {@code <Grant>}: group-URI XOR canonical-id grantee plus the permission name. */
    record AclGrant(String groupUri, String canonicalId, String permission) {
    }

    /** A parsed {@code <AccessControlPolicy>} body (PUT ?acl): owner id + grant rows. */
    record AccessControlPolicyBody(String ownerId, List<AclGrant> grants) {
    }

    static AccessControlPolicyBody parseAccessControlPolicy(byte[] body) {
        XMLStreamReader reader = null;
        try {
            reader = INPUT_FACTORY.createXMLStreamReader(new ByteArrayInputStream(body));
            String ownerId = null;
            List<AclGrant> grants = new ArrayList<>();
            boolean inOwner = false;
            boolean inGrantee = false;
            String uri = null;
            String id = null;
            String permission = null;
            while (reader.hasNext()) {
                int event = reader.next();
                if (event == XMLStreamConstants.START_ELEMENT) {
                    switch (reader.getLocalName()) {
                        case "Owner" -> inOwner = true;
                        case "Grantee" -> inGrantee = true;
                        case "ID" -> {
                            String text = reader.getElementText().trim();
                            if (inGrantee) {
                                id = text;
                            } else if (inOwner) {
                                ownerId = text;
                            }
                        }
                        case "URI" -> uri = reader.getElementText().trim();
                        case "Permission" -> permission = reader.getElementText().trim();
                        default -> { /* containers / DisplayName: ignore */ }
                    }
                } else if (event == XMLStreamConstants.END_ELEMENT) {
                    switch (reader.getLocalName()) {
                        case "Owner" -> inOwner = false;
                        case "Grantee" -> inGrantee = false;
                        case "Grant" -> {
                            if (permission == null || (uri == null && id == null)) {
                                throw new S3Exception(S3ErrorCode.MALFORMED_XML,
                                        "<Grant> needs a Grantee and a Permission");
                            }
                            grants.add(new AclGrant(uri, id, permission));
                            uri = null;
                            id = null;
                            permission = null;
                        }
                        default -> { /* ignore */ }
                    }
                }
            }
            return new AccessControlPolicyBody(ownerId, grants);
        } catch (XMLStreamException e) {
            throw new S3Exception(S3ErrorCode.MALFORMED_XML, "Malformed AccessControlPolicy body",
                    e);
        } finally {
            closeQuietly(reader);
        }
    }

    private static void closeQuietly(XMLStreamReader reader) {
        if (reader != null) {
            try {
                reader.close();
            } catch (XMLStreamException ignored) {
                // best effort
            }
        }
    }
}
