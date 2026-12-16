/**
 * Copyright (c) 2026 Original Author(s), PhonePe India Ltd.
 * <p>
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 */
package com.phonepe.dlm.zookeeper.storage;

import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import org.apache.curator.framework.CuratorFramework;
import org.apache.curator.framework.CuratorFrameworkFactory;
import org.apache.curator.retry.ExponentialBackoffRetry;
import org.apache.curator.test.TestingServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import com.phonepe.dlm.exception.DLMException;
import com.phonepe.dlm.exception.ErrorCode;
import com.phonepe.dlm.lock.level.LockLevel;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ZookeeperStoreTest {
    private static final String BASE_PATH = "/dlm-test/locks";
    private static final String LOCK_ID = "LOCK_ID";
    private static final String LOCK_ID_2 = "LOCK_ID_2";
    private static final String FARM_ID = "FA1";
    private static final String FARM_ID_2 = "FA2";
    private static final Duration TTL = Duration.ofSeconds(30);

    private TestingServer testingServer;
    private CuratorFramework curatorFramework;
    private ZookeeperStore store;

    @BeforeEach
    void setUp() throws Exception {
        testingServer = new TestingServer(true);
        curatorFramework = CuratorFrameworkFactory.newClient(
                testingServer.getConnectString(),
                new ExponentialBackoffRetry(100, 3));
        curatorFramework.start();
        curatorFramework.blockUntilConnected();

        store = new ZookeeperStore(curatorFramework, BASE_PATH);
        store.initialize();
    }

    @AfterEach
    void tearDown() throws Exception {
        if (store != null) {
            store.close();
        }
        if (testingServer != null) {
            testingServer.close();
        }
    }

    @Test
    void initialiseCreatesExpectedPaths() throws Exception {
        assertNotNull(curatorFramework.checkExists().forPath(BASE_PATH));
        assertNotNull(curatorFramework.checkExists().forPath(BASE_PATH + "/DC"));
        assertNotNull(curatorFramework.checkExists().forPath(BASE_PATH + "/XDC"));
    }

    @Test
    void writeAndRemoveForDCLockSucceeds() {
        final long acquiredAt = System.currentTimeMillis();

        store.write(LOCK_ID, LockLevel.DC, FARM_ID, TTL, acquiredAt);

        assertTrue(store.remove(LOCK_ID, LockLevel.DC, FARM_ID, acquiredAt));
    }

    @Test
    void sequentialWriteAndRemoveCyclesOnSameLockPathSucceed() {
        for (int i = 0; i < 3; i++) {
            final long acquiredAt = System.currentTimeMillis();
            store.write(LOCK_ID, LockLevel.DC, FARM_ID, TTL, acquiredAt);
            assertTrue(store.remove(LOCK_ID, LockLevel.DC, FARM_ID, acquiredAt));
        }
    }

    @Test
    void sequentialReentrantWritesRequireMatchingRemovals() {
        final long acquiredAt = System.currentTimeMillis();

        store.write(LOCK_ID, LockLevel.DC, FARM_ID, TTL, acquiredAt);
        store.write(LOCK_ID, LockLevel.DC, FARM_ID, TTL, acquiredAt + 1);

        assertTrue(store.remove(LOCK_ID, LockLevel.DC, FARM_ID, acquiredAt + 2));
        // InterProcessMutex is reentrant per thread, so a second release is required.
        assertTrue(store.remove(LOCK_ID, LockLevel.DC, FARM_ID, acquiredAt + 3));

        final DLMException exception = assertThrows(DLMException.class,
                () -> store.remove(LOCK_ID, LockLevel.DC, FARM_ID, acquiredAt + 4));
        assertEquals(ErrorCode.INTERNAL_ERROR, exception.getErrorCode());
    }

    @Test
    void sequentialWritesAndRemovalsAcrossDifferentPathsAreIndependent() {
        final long acquiredAt = System.currentTimeMillis();

        store.write(LOCK_ID, LockLevel.DC, FARM_ID, TTL, acquiredAt);
        store.write(LOCK_ID_2, LockLevel.DC, FARM_ID, TTL, acquiredAt + 1);
        store.write(LOCK_ID, LockLevel.DC, FARM_ID_2, TTL, acquiredAt + 2);

        assertTrue(store.remove(LOCK_ID_2, LockLevel.DC, FARM_ID, acquiredAt + 3));
        assertTrue(store.remove(LOCK_ID, LockLevel.DC, FARM_ID_2, acquiredAt + 4));
        assertTrue(store.remove(LOCK_ID, LockLevel.DC, FARM_ID, acquiredAt + 5));
    }

    @Test
    void removeWithoutAcquireThrowsInternalError() {
        final DLMException exception = assertThrows(DLMException.class,
                () -> store.remove(LOCK_ID, LockLevel.DC, FARM_ID, System.currentTimeMillis()));

        assertEquals(ErrorCode.INTERNAL_ERROR, exception.getErrorCode());
    }

    @Test
    void writeAfterCloseThrowsLockUnavailable() {
        store.close();
        store = null;

        final DLMException exception = assertThrows(DLMException.class,
                () -> new ZookeeperStore(curatorFramework, BASE_PATH)
                        .write(LOCK_ID, LockLevel.DC, FARM_ID, TTL, System.currentTimeMillis()));

        assertEquals(ErrorCode.LOCK_UNAVAILABLE, exception.getErrorCode());
    }

    @Test
    void xdcLockLevelIsUnsupportedForWriteAndRemove() {
        assertThrows(UnsupportedOperationException.class,
                () -> store.write(LOCK_ID, LockLevel.XDC, FARM_ID, TTL, System.currentTimeMillis()));
        assertThrows(UnsupportedOperationException.class,
                () -> store.remove(LOCK_ID, LockLevel.XDC, FARM_ID, System.currentTimeMillis()));
    }

    @Test
    void initializeNormalizesBasePath() throws Exception {
        final ZookeeperStore customBasePathStore = new ZookeeperStore(curatorFramework, "custom/locks/");
        customBasePathStore.initialize();

        assertNotNull(curatorFramework.checkExists().forPath("/custom/locks"));
        assertNotNull(curatorFramework.checkExists().forPath("/custom/locks/DC"));
        assertNotNull(curatorFramework.checkExists().forPath("/custom/locks/XDC"));
    }

    @Test
    void concurrentStoresSerializeAccessForSameLockPath() throws Exception {
        final CuratorFramework secondCuratorFramework = CuratorFrameworkFactory.newClient(
                testingServer.getConnectString(),
                new ExponentialBackoffRetry(100, 3));
        secondCuratorFramework.start();
        secondCuratorFramework.blockUntilConnected();

        final ZookeeperStore secondStore = new ZookeeperStore(secondCuratorFramework, BASE_PATH);
        secondStore.initialize();

        final ExecutorService executorService = Executors.newSingleThreadExecutor();
        final CountDownLatch attemptStarted = new CountDownLatch(1);

        store.write(LOCK_ID, LockLevel.DC, FARM_ID, Duration.ofSeconds(5), System.currentTimeMillis());

        final Future<Boolean> secondOwnerWork = executorService.submit(() -> {
            attemptStarted.countDown();
            secondStore.write(LOCK_ID, LockLevel.DC, FARM_ID, Duration.ofSeconds(5), System.currentTimeMillis());
            return secondStore.remove(LOCK_ID, LockLevel.DC, FARM_ID, System.currentTimeMillis());
        });

        try {
            assertTrue(attemptStarted.await(1, TimeUnit.SECONDS));
            Thread.sleep(250);
            assertFalse(secondOwnerWork.isDone(), "Second owner should wait until first owner releases");

            assertTrue(store.remove(LOCK_ID, LockLevel.DC, FARM_ID, System.currentTimeMillis()));
            assertTrue(secondOwnerWork.get(3, TimeUnit.SECONDS));
        } finally {
            executorService.shutdownNow();
            secondStore.close();
        }
    }
}
