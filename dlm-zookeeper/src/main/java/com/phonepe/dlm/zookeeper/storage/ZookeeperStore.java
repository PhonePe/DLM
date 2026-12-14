/**
 * Copyright (c) 2024 Original Author(s), PhonePe India Pvt. Ltd.
 * <p>
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 * <p>
 * http://www.apache.org/licenses/LICENSE-2.0
 * <p>
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.phonepe.dlm.zookeeper.storage;

import com.phonepe.dlm.common.Constants;
import com.phonepe.dlm.exception.DLMException;
import com.phonepe.dlm.exception.ErrorCode;
import com.phonepe.dlm.lock.level.LockLevel;
import com.phonepe.dlm.lock.storage.ILockStore;
import org.apache.curator.framework.CuratorFramework;
import org.apache.zookeeper.KeeperException;
import org.apache.zookeeper.data.Stat;

import java.nio.charset.StandardCharsets;
import java.time.Duration;

/**
 * ZooKeeper-backed {@link ILockStore} implementation.
 *
 * <p>Lock node payload format: {@code <acquiredAt>:<ttlMillis>}.
 */
public class ZookeeperStore implements ILockStore {
    private static final String DEFAULT_BASE_PATH = "/dlm/locks";
    private static final String PAYLOAD_SEPARATOR = ":";

    private final CuratorFramework curatorFramework;
    private final String basePath;

    public ZookeeperStore(final CuratorFramework curatorFramework) {
        this(curatorFramework, DEFAULT_BASE_PATH);
    }

    public ZookeeperStore(final CuratorFramework curatorFramework, final String basePath) {
        this.curatorFramework = curatorFramework;
        this.basePath = sanitiseBasePath(basePath);
    }

    @Override
    public void initialize() {
        try {
            createIfMissing(basePath);
            createIfMissing(basePath + "/" + LockLevel.DC.getValue());
            createIfMissing(basePath + "/" + LockLevel.XDC.getValue());
        } catch (Exception e) {
            throw connectionError("Error initialising ZooKeeper lock paths", e);
        }
    }

    @Override
    public void write(final String lockId,
                      final LockLevel lockLevel,
                      final String farmId,
                      final Duration ttlSeconds,
                      final long acquiredAt) {
        final String lockPath = getLockPath(lockId, lockLevel, farmId);
        final byte[] payload = encodePayload(acquiredAt, ttlSeconds);

        for (; ; ) {
            try {
                curatorFramework.create().creatingParentsIfNeeded().forPath(lockPath, payload);
                return;
            } catch (KeeperException.NodeExistsException ignored) {
                if (!tryRemoveIfExpired(lockPath)) {
                    throw lockUnavailable(lockId);
                }
            } catch (Exception e) {
                throw connectionError(String.format("Error writing lock in ZooKeeper [id = %s]", lockId), e);
            }
        }
    }

    @Override
    public boolean remove(final String lockId,
                          final LockLevel lockLevel,
                          final String farmId,
                          final long acquiredAt) {
        final String lockPath = getLockPath(lockId, lockLevel, farmId);
        try {
            final Stat stat = new Stat();
            final byte[] payload = curatorFramework.getData().storingStatIn(stat).forPath(lockPath);
            final LockPayload lockPayload = decodePayload(payload);
            if (lockPayload.acquiredAt != acquiredAt) {
                return false;
            }
            curatorFramework.delete().withVersion(stat.getVersion()).forPath(lockPath);
            return true;
        } catch (KeeperException.NoNodeException | KeeperException.BadVersionException ignored) {
            return false;
        } catch (Exception e) {
            throw connectionError(String.format("Error removing lock in ZooKeeper [id = %s]", lockId), e);
        }
    }

    @Override
    public void close() {
        try {
            curatorFramework.close();
        } catch (Exception e) {
            throw DLMException.propagate(e);
        }
    }

    private boolean tryRemoveIfExpired(final String lockPath) {
        try {
            final Stat stat = new Stat();
            final byte[] payload = curatorFramework.getData().storingStatIn(stat).forPath(lockPath);
            final LockPayload existing = decodePayload(payload);
            if (!isExpired(existing)) {
                return false;
            }
            curatorFramework.delete().withVersion(stat.getVersion()).forPath(lockPath);
            return true;
        } catch (KeeperException.NoNodeException | KeeperException.BadVersionException ignored) {
            return true;
        } catch (Exception e) {
            throw connectionError("Error checking existing lock node", e);
        }
    }

    private String getLockPath(final String lockId, final LockLevel lockLevel, final String farmId) {
        return lockLevel.accept(new LockLevel.Visitor<>() {
            @Override
            public String visitDC() {
                return String.join("/", basePath, lockLevel.getValue(), farmId, lockId);
            }

            @Override
            public String visitXDC() {
                return String.join("/", basePath, lockLevel.getValue(), lockId);
            }
        });
    }

    private static byte[] encodePayload(final long acquiredAt, final Duration ttlSeconds) {
        final long ttlMillis = ttlSeconds.toMillis();
        final String payload = acquiredAt + PAYLOAD_SEPARATOR + ttlMillis;
        return payload.getBytes(StandardCharsets.UTF_8);
    }

    private static LockPayload decodePayload(final byte[] payload) {
        final String raw = new String(payload, StandardCharsets.UTF_8);
        final String[] parts = raw.split(PAYLOAD_SEPARATOR, 2);
        if (parts.length != 2) {
            throw DLMException.builder()
                    .errorCode(ErrorCode.INTERNAL_ERROR)
                    .message("Invalid lock payload format")
                    .build();
        }
        try {
            return new LockPayload(Long.parseLong(parts[0]), Long.parseLong(parts[1]));
        } catch (NumberFormatException e) {
            throw DLMException.builder()
                    .cause(e)
                    .errorCode(ErrorCode.INTERNAL_ERROR)
                    .message("Invalid lock payload values")
                    .build();
        }
    }

    private static boolean isExpired(final LockPayload payload) {
        return System.currentTimeMillis() - payload.acquiredAt >= payload.ttlMillis;
    }

    private void createIfMissing(final String path) throws Exception {
        try {
            curatorFramework.create().creatingParentsIfNeeded().forPath(path);
        } catch (KeeperException.NodeExistsException ignored) {
            // idempotent initialize
        }
    }

    private DLMException lockUnavailable(final String lockId) {
        return DLMException.builder()
                .errorCode(ErrorCode.LOCK_UNAVAILABLE)
                .message(String.format("Error acquiring lock in ZooKeeper [id = %s]", lockId))
                .build();
    }

    private DLMException connectionError(final String message, final Exception cause) {
        return DLMException.builder()
                .cause(cause)
                .errorCode(ErrorCode.CONNECTION_ERROR)
                .message(message)
                .build();
    }

    private static String sanitiseBasePath(final String rawBasePath) {
        if (rawBasePath == null || rawBasePath.isBlank()) {
            return DEFAULT_BASE_PATH;
        }
        final String normalized = rawBasePath.startsWith("/") ? rawBasePath : "/" + rawBasePath;
        if (Constants.DELIMITER.equals(normalized)) {
            return DEFAULT_BASE_PATH;
        }
        return normalized.endsWith("/") && normalized.length() > 1
                ? normalized.substring(0, normalized.length() - 1)
                : normalized;
    }

    private static final class LockPayload {
        private final long acquiredAt;
        private final long ttlMillis;

        private LockPayload(final long acquiredAt, final long ttlMillis) {
            this.acquiredAt = acquiredAt;
            this.ttlMillis = ttlMillis;
        }
    }
}
