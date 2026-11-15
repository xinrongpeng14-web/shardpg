# Node 65 control-prefix catch-up observation

Observed on 2026-11-09 at approximately 16:13–16:15 UTC in the disposable
container `shardpg-complete-repair-20261102`. This is a bounded observation of
the original r515 operation, not a complete log capture or a fault diagnosis.
The selected lines below contain no credentials. The original node logs were
not altered. A status-function observation may trigger ordinary recovery or
projection repair, so it is not necessarily physically read-only.

## Exact selected leader log lines

Source: `/work/scale-e2e-v8/node1/server.log`. The following are verbatim
selected lines from its last 500,000 bytes as observed; the un-timestamped line
was returned without its own timestamp and is not attributed to either adjacent
timestamped line.

```text
2026-11-09 16:02:20.357 UTC [1111929] WARNING:  pg_raft: 共识 tick 耗时 23842 ms（选举超时 30000 ms）：最慢的组 0 占 0 ms，合并心跳往返 23842 ms；期间本节点作为 leader 的各组心跳断档，follower 可能超时改选（P7-N17：同步 RPC 被慢 peer 拖住 / CPU 饱和）
WARNING:  pg_raft: 合并心跳里组 0 处理失败：canceling statement due to lock timeout
2026-11-09 16:12:23.551 UTC [1111929] WARNING:  pg_raft: 共识 tick 耗时 29214 ms（选举超时 30000 ms）：最慢的组 0 占 0 ms，合并心跳往返 29214 ms；期间本节点作为 leader 的各组心跳断档，follower 可能超时改选（P7-N17：同步 RPC 被慢 peer 拖住 / CPU 饱和）
2026-11-09 16:13:57.503 UTC [1111929] WARNING:  pg_raft: 共识 tick 耗时 15254 ms（选举超时 30000 ms）：最慢的组 0 占 0 ms，合并心跳往返 15254 ms；期间本节点作为 leader 的各组心跳断档，follower 可能超时改选（P7-N17：同步 RPC 被慢 peer 拖住 / CPU 饱和）
```

## Exact selected target log lines

Source: `/work/scale-e2e-v8/node65/shardpgctl.log`. The following are verbatim
selected lines from the scanned log tail.

```text
2026-11-09 15:54:44.361 UTC [3185653] LOG:  could not receive data from client: Connection reset by peer
2026-11-09 15:55:48.757 UTC [3185983] LOG:  could not send data to client: Broken pipe
2026-11-09 15:55:48.786 UTC [3185983] FATAL:  connection to client lost
2026-11-09 16:11:05.050 UTC [3190056] LOG:  could not receive data from client: Connection reset by peer
2026-11-09 16:12:19.573 UTC [3190322] LOG:  could not receive data from client: Connection reset by peer
2026-11-09 16:13:25.326 UTC [3190624] LOG:  could not receive data from client: Connection reset by peer
```

## Progress sampled by the already-running r515 process

Source: `/work/scale-e2e-v8/evidence/resume-node65-original-r515/result.json`.
These are snapshots, not a simultaneous distributed consensus measurement.
At the last check `retry_started=false`, `request_status=not_submitted`, and
the process had not reported `finished`.

| Sample UTC | Leader commit | Node 65 commit / applied | Quorum observed |
| --- | ---: | ---: | --- |
| 16:11:08.602943 | 931 | 793 / 793 | true |
| 16:12:25.493835 | 931 | 794 / 794 | false |
| 16:13:13.841914 | 931 | 797 / 797 | false |
| 16:14:07.810723 | 931 | 797 / 797 | false |
| 16:15:01.011796 | 931 | 811 / 811 | true |

The leader log establishes slow merged-heartbeat round trips and a group 0 lock
timeout. Its message suggests a slow peer or CPU saturation as possibilities;
neither is proven here. Target connection resets and the broken pipe are real
log observations, but their relationship to the catch-up stream is not known.
The target advanced again after a slow interval, so this sample does not prove
a permanent stall. No matching fsync/disk I/O error was found in the scanned
log tails; that limited search cannot establish that storage is healthy.
