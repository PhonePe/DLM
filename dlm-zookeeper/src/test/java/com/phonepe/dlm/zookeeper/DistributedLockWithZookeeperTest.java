/**
 * Copyright (c) 2024 Original Author(s), PhonePe India Pvt. Ltd.
 * <p>
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 */
package com.phonepe.dlm.zookeeper;

import com.phonepe.dlm.DistributedLockManager;
import com.phonepe.dlm.exception.DLMException;
import com.phonepe.dlm.exception.ErrorCode;
import com.phonepe.dlm.lock.Lock;
import com.phonepe.dlm.lock.base.LockBase;
import com.phonepe.dlm.lock.level.LockLevel;
import com.phonepe.dlm.lock.mode.LockMode;
import com.phonepe.dlm.zookeeper.storage.ZookeeperStore;
import org.apache.curator.framework.CuratorFramework;
import org.apache.curator.framework.CuratorFrameworkFactory;
import org.apache.curator.retry.ExponentialBackoffRetry;
import org.apache.curator.test.TestingServer;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DistributedLockWithZookeeperTest {
    private static final String CLIENT_ID = "CLIENT_ID";
    private static final String FARM_ID = "FA1";

    private TestingServer testingServer;
    private CuratorFramework curatorFramework;
    private DistributedLockManager lockManager;

    @BeforeEach
    void setUp() throws Exception {
        testingServer = new TestingServer(true);
        curatorFramework = CuratorFrameworkFactory.newClient(
                testingServer.getConnectString(),
                new ExponentialBackoffRetry(100, 3));
        curatorFramework.start();
        curatorFramework.blockUntilConnected();

        lockManager = DistributedLockManager.builder()
                .clientId(CLIENT_ID)
                .farmId(FARM_ID)
                .lockBase(LockBase.builder()
                        .mode(LockMode.EXCLUSIVE)
                        .lockStore(new ZookeeperStore(curatorFramework))
                        .build())
                .build();
        lockManager.initialize();
    }

    @AfterEach
    void tearDown() throws Exception {
        if (lockManager != null) {
            lockManager.destroy();
        }
        if (testingServer != null) {
            testingServer.close();
        }
    }

    @Test
    void lockPositiveSiloDCTest() {
        final Lock lock = lockManager.getLockInstance("LOCK_ID", LockLevel.DC);
        lockManager.tryAcquireLock(lock);
        assertTrue(lock.getAcquiredStatus().get());

        boolean released = lockManager.releaseLock(lock);
        assertTrue(released);
        assertFalse(lock.getAcquiredStatus().get());

        released = lockManager.releaseLock(lock);
        assertFalse(released);
    }

    @Test
    void lockPositiveXDCTest() {
        final Lock lock = lockManager.getLockInstance("LOCK_ID", LockLevel.XDC);
        lockManager.tryAcquireLock(lock);
        assertTrue(lock.getAcquiredStatus().get());

        boolean released = lockManager.releaseLock(lock);
        assertTrue(released);
        assertFalse(lock.getAcquiredStatus().get());

        released = lockManager.releaseLock(lock);
        assertFalse(released);
    }

    @Test
    void lockUnavailableForTryAcquireLockWithDifferentInstance() {
        final Lock holderA = lockManager.getLockInstance("LOCK_ID", LockLevel.DC);
        lockManager.tryAcquireLock(holderA);

        final Lock holderB = lockManager.getLockInstance("LOCK_ID", LockLevel.DC);
        final DLMException exception = assertThrows(DLMException.class,
                () -> lockManager.tryAcquireLock(holderB));

        assertEquals(ErrorCode.LOCK_UNAVAILABLE, exception.getErrorCode());
    }

    @Test
    void releaseAfterExpiryDoesNotRemoveReacquiredLock() {
        final Lock holderA = lockManager.getLockInstance("LOCK_ID", LockLevel.DC);
        lockManager.tryAcquireLock(holderA, Duration.ofSeconds(1));

        final Lock holderB = lockManager.getLockInstance("LOCK_ID", LockLevel.DC);
        awaitAcquire(holderB, Duration.ofSeconds(20));

        assertFalse(lockManager.releaseLock(holderA));
        assertFalse(holderA.getAcquiredStatus().get());

        final Lock holderC = lockManager.getLockInstance("LOCK_ID", LockLevel.DC);
        final DLMException exception = assertThrows(DLMException.class, () -> lockManager.tryAcquireLock(holderC));
        assertEquals(ErrorCode.LOCK_UNAVAILABLE, exception.getErrorCode());

        assertTrue(lockManager.releaseLock(holderB));
        lockManager.tryAcquireLock(holderC);
        assertTrue(holderC.getAcquiredStatus().get());
    }

    private void awaitAcquire(final Lock lock, final Duration atMost) {
        Awaitility.await()
                .atMost(atMost)
                .pollInterval(Duration.ofMillis(200))
                .ignoreException(DLMException.class)
                .until(() -> {
                    lockManager.tryAcquireLock(lock, Duration.ofSeconds(30));
                    return lock.getAcquiredStatus().get();
                });
    }
}
