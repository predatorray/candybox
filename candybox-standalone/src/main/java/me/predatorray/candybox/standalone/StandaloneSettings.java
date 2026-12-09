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
package me.predatorray.candybox.standalone;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import me.predatorray.candybox.common.BoxName;
import me.predatorray.candybox.s3.S3GatewayConfig;
import me.predatorray.candybox.server.ServerConfig;

/**
 * The standalone launcher's settings, read from the environment. The launcher-specific variables
 * are listed below; every other {@code CANDYBOX_*} variable keeps its usual meaning for the node
 * and the gateway (for example {@code CANDYBOX_S3_REGION} or {@code CANDYBOX_PARTITIONS_PER_BOX_DEFAULT}),
 * except the addresses and ports the launcher wires itself.
 *
 * <ul>
 *   <li>{@code CANDYBOX_S3_ACCESS_KEY} / {@code CANDYBOX_S3_SECRET_KEY}: the S3 credentials
 *       (default {@code candybox} / {@code candyboxsecret}), mapped to principal
 *       {@code User:<access key>}. When {@code CANDYBOX_AUTH_CREDENTIALS_FILE} names a credentials
 *       file of your own, that file is used instead and the access key only names the owner of
 *       the initial buckets.</li>
 *   <li>{@code CANDYBOX_S3_INITIAL_BUCKETS}: comma-separated buckets to create before readiness,
 *       owned by the access key's principal.</li>
 *   <li>{@code CANDYBOX_STANDALONE_BOOKIES}: in-process bookies (default 1). Every ledger uses all
 *       of them: E = Qw = bookies, Qa = a majority.</li>
 *   <li>{@code CANDYBOX_STANDALONE_ZK_PORT} (2181), {@code CANDYBOX_STANDALONE_NODE_PORT} (9709),
 *       {@code CANDYBOX_STANDALONE_NODE_HEALTH_PORT} (9710) and
 *       {@code CANDYBOX_STANDALONE_S3_HEALTH_PORT} (9712). The S3 listener is the gateway's usual
 *       {@code CANDYBOX_S3_BIND} (default {@code 127.0.0.1:9711}; the image sets
 *       {@code 0.0.0.0:9711}). The embedded ZooKeeper and the bookies listen on all
 *       interfaces without authentication.</li>
 * </ul>
 */
record StandaloneSettings(String accessKey, String secretKey, List<String> initialBuckets,
                          int bookies, int zkPort, int nodePort, int nodeHealthPort,
                          int s3HealthPort) {

    static final String DEFAULT_ACCESS_KEY = "candybox";
    static final String DEFAULT_SECRET_KEY = "candyboxsecret";
    static final int DEFAULT_BOOKIES = 1;
    static final int DEFAULT_ZK_PORT = 2181;
    static final int DEFAULT_NODE_PORT = 9709;
    static final int DEFAULT_NODE_HEALTH_PORT = 9710;
    static final int DEFAULT_S3_HEALTH_PORT = 9712;
    static final int NODE_ID = 1;

    StandaloneSettings {
        if (accessKey.isBlank() || secretKey.isBlank()) {
            throw new IllegalArgumentException("The S3 access key and secret key must not be blank");
        }
        if (bookies < 1) {
            throw new IllegalArgumentException("CANDYBOX_STANDALONE_BOOKIES must be >= 1, got " + bookies);
        }
        initialBuckets = List.copyOf(initialBuckets);
    }

    static StandaloneSettings fromEnv(Map<String, String> env) {
        return new StandaloneSettings(
                get(env, "CANDYBOX_S3_ACCESS_KEY", DEFAULT_ACCESS_KEY),
                get(env, "CANDYBOX_S3_SECRET_KEY", DEFAULT_SECRET_KEY),
                parseBuckets(get(env, "CANDYBOX_S3_INITIAL_BUCKETS", "")),
                intValue(env, "CANDYBOX_STANDALONE_BOOKIES", DEFAULT_BOOKIES),
                port(env, "CANDYBOX_STANDALONE_ZK_PORT", DEFAULT_ZK_PORT),
                port(env, "CANDYBOX_STANDALONE_NODE_PORT", DEFAULT_NODE_PORT),
                port(env, "CANDYBOX_STANDALONE_NODE_HEALTH_PORT", DEFAULT_NODE_HEALTH_PORT),
                port(env, "CANDYBOX_STANDALONE_S3_HEALTH_PORT", DEFAULT_S3_HEALTH_PORT));
    }

    /** Whether the well-known default secret is in use (the launcher warns about it). */
    boolean usesDefaultSecret() {
        return DEFAULT_SECRET_KEY.equals(secretKey);
    }

    /** {@code E/Qw/Qa} for every ledger role: all bookies, acknowledged by a majority. */
    String quorum() {
        return bookies + "/" + bookies + "/" + (bookies / 2 + 1);
    }

    /**
     * The node's configuration. Launcher defaults sit below the environment, but the wiring keys
     * (node id, addresses, ports, ZooKeeper and BookKeeper locations) always win, so a stray
     * {@code CANDYBOX_ZOOKEEPER_CONNECT} cannot point the node away from its embedded cluster.
     */
    ServerConfig nodeConfig(String zkConnect, String metadataServiceUri, Path dataDir,
                            Map<String, String> env) {
        Properties props = new Properties();
        props.setProperty("ledger.password", "candybox");
        props.setProperty("data.dir", dataDir.toString());
        props.setProperty("log.dir", dataDir.toString());
        // No partition balancer: the single node takes every partition when a Box is created, so
        // there is nothing to balance, and a running balancer races CandyboxNode.createBox (it can
        // try to open a partition that does not exist yet and make the create fail).
        props.setProperty("balancer.interval.millis", "0");
        for (String role : List.of("wal", "manifest", "sstable", "syrup")) {
            props.setProperty("quorum." + role, quorum());
        }
        Map<String, String> wired = new HashMap<>(env);
        wired.put("CANDYBOX_NODE_ID", Integer.toString(NODE_ID));
        wired.put("CANDYBOX_SERVER_BIND", "127.0.0.1:" + nodePort);
        wired.put("CANDYBOX_ADVERTISED", "127.0.0.1:" + nodePort);
        wired.put("CANDYBOX_HEALTH_PORT", Integer.toString(nodeHealthPort));
        wired.put("CANDYBOX_ZOOKEEPER_CONNECT", zkConnect);
        wired.put("CANDYBOX_COORDINATION_CONNECT", zkConnect);
        wired.put("CANDYBOX_BOOKKEEPER_METADATASERVICEURI", metadataServiceUri);
        return ServerConfig.fromProperties(props, wired);
    }

    /**
     * The gateway's configuration: SigV4 on by default (accepting any signing region) and {@code credentialsFile} as the default
     * credentials file; the environment may override both (and the region, bind address, limits).
     */
    S3GatewayConfig gatewayConfig(String zkConnect, Path credentialsFile, Map<String, String> env) {
        Properties props = new Properties();
        // Loopback by default: a binary on a laptop or shared CI host must not offer well-known
        // credentials to the network. The image sets CANDYBOX_S3_BIND=0.0.0.0:9711.
        props.setProperty("s3.bind", "127.0.0.1:" + S3GatewayConfig.DEFAULT_PORT);
        props.setProperty("s3.auth.enabled", "true");
        // Like a MinIO test fixture: accept SigV4 signed for any region (clients and SDKs often
        // default to a region of their own). CANDYBOX_S3_AUTH_ANY_REGION=false restores the check.
        props.setProperty("s3.auth.any-region", "true");
        props.setProperty("auth.credentials.file", credentialsFile.toString());
        Map<String, String> wired = new HashMap<>(env);
        wired.put("CANDYBOX_ZOOKEEPER_CONNECT", zkConnect);
        wired.put("CANDYBOX_HEALTH_PORT", Integer.toString(s3HealthPort));
        return S3GatewayConfig.fromProperties(props, wired);
    }

    /** The generated credentials file: one S3 key, mapped to {@code User:<access key>}. */
    Properties credentials() {
        Properties creds = new Properties();
        creds.setProperty("s3.key." + accessKey + ".secret", secretKey);
        creds.setProperty("s3.key." + accessKey + ".principal", "User:" + accessKey);
        return creds;
    }

    static List<String> parseBuckets(String value) {
        LinkedHashSet<String> out = new LinkedHashSet<>();
        for (String raw : value.split(",")) {
            String name = raw.trim();
            if (!name.isEmpty()) {
                try {
                    out.add(BoxName.of(name).value());
                } catch (RuntimeException e) {
                    throw new IllegalArgumentException(
                            "CANDYBOX_S3_INITIAL_BUCKETS: " + e.getMessage(), e);
                }
            }
        }
        return new ArrayList<>(out);
    }

    private static String get(Map<String, String> env, String name, String defaultValue) {
        String v = env.get(name);
        return v == null || v.isBlank() ? defaultValue : v.trim();
    }

    private static int intValue(Map<String, String> env, String name, int defaultValue) {
        String v = get(env, name, null);
        if (v == null) {
            return defaultValue;
        }
        try {
            return Integer.parseInt(v);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(name + " must be an integer, got '" + v + "'", e);
        }
    }

    private static int port(Map<String, String> env, String name, int defaultValue) {
        int p = intValue(env, name, defaultValue);
        if (p < 1 || p > 65535) {
            throw new IllegalArgumentException(name + " must be a port in 1..65535, got " + p);
        }
        return p;
    }
}
