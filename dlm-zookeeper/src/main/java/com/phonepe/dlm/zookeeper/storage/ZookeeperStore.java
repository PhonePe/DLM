/**
 * Copyright (c) 2026 Original Author(s), PhonePe India Ltd.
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

import java.time.Duration;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import org.apache.curator.framework.CuratorFramework;
import org.apache.curator.framework.recipes.locks.InterProcessMutex;
import org.apache.zookeeper.KeeperException;

import com.google.common.collect.Maps;
import com.phonepe.dlm.common.Constants;
import com.phonepe.dlm.exception.DLMException;
import com.phonepe.dlm.exception.ErrorCode;
import com.phonepe.dlm.lock.level.LockLevel;
import com.phonepe.dlm.lock.storage.ILockStore;

/**
 * ZooKeeper-backed {@link ILockStore} implementation.
 *
 * <p>
 * Lock node payload format: {@code <acquiredAt>:<ttlMillis>}.
 */
public class ZookeeperStore implements ILockStore {
    private static final String PATH_SEPARATOR = "/";
    private static final String DEFAULT_BASE_PATH = "/dlm/locks";

    private final CuratorFramework curatorFramework;
    private final String basePath;
    private final Map<String, InterProcessMutex> mutexCache = Maps.newConcurrentMap();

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
            createIfMissing(basePath + PATH_SEPARATOR + LockLevel.DC.getValue());
            createIfMissing(basePath + PATH_SEPARATOR + LockLevel.XDC.getValue());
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
        final InterProcessMutex mutex = mutexCache.computeIfAbsent(lockPath,
                path -> new InterProcessMutex(curatorFramework, path));
        try {
            mutex.acquire(ttlSeconds.getSeconds(), TimeUnit.SECONDS);
        } catch (Exception e) {
            throw DLMException.builder()
                    .cause(e)
                    .errorCode(ErrorCode.LOCK_UNAVAILABLE)
                    .message(String.format("Error acquiring mutex for lock path: %s", lockPath))
                    .build();
        }
    }

    @Override
    public boolean remove(final String lockId, final LockLevel lockLevel, final String farmId, final long acquiredAt) {
        final String lockPath = getLockPath(lockId, lockLevel, farmId);

        final InterProcessMutex mutex = mutexCache.computeIfAbsent(lockPath,
                path -> new InterProcessMutex(curatorFramework, path));
        try {
            mutex.release();
            return true;
        } catch (Exception e) {
            throw DLMException.builder()
                    .cause(e)
                    .errorCode(ErrorCode.INTERNAL_ERROR)
                    .message(String.format("Error releasing mutex for lock path: %s", lockPath))
                    .build();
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

    private String getLockPath(final String lockId, final LockLevel lockLevel, final String farmId) {
        return lockLevel.accept(new LockLevel.Visitor<>() {
            @Override
            public String visitDC() {
                return String.join(PATH_SEPARATOR, basePath, lockLevel.getValue(), farmId, lockId);
            }

            @Override
            public String visitXDC() {
                throw new UnsupportedOperationException("XDC lock level is not supported in ZookeeperStore");
            }
        });
    }

    private void createIfMissing(final String path) throws Exception {
        try {
            curatorFramework.create()
                    .creatingParentsIfNeeded()
                    .forPath(path);
        } catch (KeeperException.NodeExistsException ignored) {
            // idempotent initialize
        }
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
        final String normalized = rawBasePath.startsWith(PATH_SEPARATOR) ? rawBasePath : PATH_SEPARATOR + rawBasePath;
        if (Constants.DELIMITER.equals(normalized)) {
            return DEFAULT_BASE_PATH;
        }
        return normalized.endsWith(PATH_SEPARATOR) && normalized.length() > 1
                ? normalized.substring(0, normalized.length() - 1)
                : normalized;
    }

}
