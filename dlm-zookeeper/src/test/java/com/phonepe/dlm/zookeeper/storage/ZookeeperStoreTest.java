/**
 * Copyright (c) 2024 Original Author(s), PhonePe India Pvt. Ltd.
 * <p>
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 */
package com.phonepe.dlm.zookeeper.storage;

import com.phonepe.dlm.exception.DLMException;
import com.phonepe.dlm.exception.ErrorCode;
import com.phonepe.dlm.lock.level.LockLevel;
import org.apache.curator.framework.CuratorFramework;
import org.apache.curator.framework.CuratorFrameworkFactory;
import org.apache.curator.retry.ExponentialBackoffRetry;
import org.apache.curator.test.TestingServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ZookeeperStoreTest {
    private static final String BASE_PATH = "/dlm-test/locks";
    private static final String LOCK_ID = "LOCK_ID";
    private static final String FARM_ID = "FA1";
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
    void ownerCheckedRemoveDeletesOwnLock() throws Exception {
        final long acquiredAt = System.currentTimeMillis();

        store.write(LOCK_ID, LockLevel.DC, FARM_ID, TTL, acquiredAt);

        assertTrue(store.remove(LOCK_ID, LockLevel.DC, FARM_ID, acquiredAt));
        assertNull(curatorFramework.checkExists().forPath(dcPath(LOCK_ID, FARM_ID)));
    }

    @Test
    void writeThrowsLockUnavailableWhenLiveLockExists() {
        final long acquiredAt = System.currentTimeMillis();
        store.write(LOCK_ID, LockLevel.DC, FARM_ID, TTL, acquiredAt);

        final DLMException exception = assertThrows(DLMException.class,
                () -> store.write(LOCK_ID, LockLevel.DC, FARM_ID, TTL, acquiredAt + 1_000));

        assertEquals(ErrorCode.LOCK_UNAVAILABLE, exception.getErrorCode());
    }

    @Test
    void expiredLockCanBeTakenOverAndOldOwnerCannotRemove() {
        final long holderAAcquiredAt = System.currentTimeMillis();
        store.write(LOCK_ID, LockLevel.DC, FARM_ID, Duration.ofSeconds(1), holderAAcquiredAt);

        waitForExpiry(Duration.ofSeconds(1));

        final long holderBAcquiredAt = System.currentTimeMillis();
        store.write(LOCK_ID, LockLevel.DC, FARM_ID, Duration.ofSeconds(30), holderBAcquiredAt);

        assertFalse(store.remove(LOCK_ID, LockLevel.DC, FARM_ID, holderAAcquiredAt));
        assertTrue(store.remove(LOCK_ID, LockLevel.DC, FARM_ID, holderBAcquiredAt));
    }

    @Test
    void removeReturnsFalseWhenLockMissing() {
        assertFalse(store.remove(LOCK_ID, LockLevel.DC, FARM_ID, System.currentTimeMillis()));
    }

    private static String dcPath(final String lockId, final String farmId) {
        return BASE_PATH + "/DC/" + farmId + "/" + lockId;
    }

    private static void waitForExpiry(final Duration ttl) {
        try {
            Thread.sleep(ttl.toMillis() + 200);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw DLMException.propagate(e);
        }
    }
}
