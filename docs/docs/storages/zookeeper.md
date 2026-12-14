# ZooKeeper Backend

Use `ZookeeperStore` when your platform standard is Apache ZooKeeper and you want lock operations backed by Curator.

## Dependency

```xml
<dependency>
  <groupId>com.phonepe</groupId>
  <artifactId>dlm-zookeeper</artifactId>
  <version>${dlm.version}</version>
</dependency>
```

This module includes:

```xml
<dependency>
  <groupId>org.apache.curator</groupId>
  <artifactId>curator-client</artifactId>
</dependency>
```

## Configuration

```java
ZookeeperStore store = new ZookeeperStore(curatorFramework);
// or choose a custom base path
ZookeeperStore customPathStore = new ZookeeperStore(curatorFramework, "/myapp/dlm/locks");
```

| Parameter | Type | Description |
|-----------|------|-------------|
| `curatorFramework` | `CuratorFramework` | An already-created Curator client used for all ZooKeeper operations. |
| `basePath` | `String` | Root znode path for lock nodes. Defaults to `/dlm/locks`. |

## Path layout

ZooKeeper lock paths are built from lock level and scope:

| Lock Level | Path format |
|------------|-------------|
| `DC` | `<basePath>/DC/<farmId>/<lockId>` |
| `XDC` | `<basePath>/XDC/<lockId>` |

## How locking works

- `write(...)` creates a lock znode only if absent.
- If a node already exists, DLM reads its payload (`acquiredAt:ttlMillis`).
- If the existing lock is still live, DLM throws `DLMException` with `ErrorCode.LOCK_UNAVAILABLE`.
- If the existing lock has expired, DLM removes it with version-check and retries create.

The node payload carries ownership and expiry metadata:

| Payload field | Meaning |
|---------------|---------|
| `acquiredAt` | Epoch millis acquisition stamp for ownership checks |
| `ttlMillis` | TTL for expiry evaluation during contention |

## Release

Release is ownership-checked:

1. Read node data and znode version.
2. Verify payload `acquiredAt` equals the caller's acquisition stamp.
3. Delete with `withVersion(version)`.

`remove(...)` returns:

- `true` when the caller's lock node is deleted.
- `false` when node is gone, version changed, or ownership stamp differs.

!!! note
    ZooKeeper does not provide TTL semantics in the same form as Aerospike/HBase lock records.
    If you implement a ZooKeeper store, model lock expiry explicitly (for example via lease metadata + periodic cleanup) while preserving ownership-safe release.

## Initialization and cleanup

- `initialize()` creates base paths (`<basePath>/DC`, `<basePath>/XDC`) idempotently.
- `close()` closes the provided `CuratorFramework`.

!!! note
    If your application shares the Curator client across components, coordinate lifecycle carefully because `lockManager.destroy()` will call `close()` on the store.
