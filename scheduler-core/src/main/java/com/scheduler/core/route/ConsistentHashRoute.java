package com.scheduler.core.route;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.List;
import java.util.SortedMap;
import java.util.TreeMap;

/**
 * 一致性哈希路由：160 个虚拟节点的哈希环，key=taskId
 * 相同 taskId 始终路由到同一 Worker（利用 Worker 本地缓存）
 */
public class ConsistentHashRoute implements RouteStrategy {

    private static final int VIRTUAL_NODE_COUNT = 160;

    @Override
    public WorkerInfo route(long taskId, List<WorkerInfo> workers) {
        if (workers == null || workers.isEmpty()) return null;
        // 构建哈希环
        TreeMap<Long, WorkerInfo> ring = new TreeMap<>();
        for (WorkerInfo worker : workers) {
            for (int i = 0; i < VIRTUAL_NODE_COUNT; i++) {
                String virtualKey = worker.workerId() + "#VN" + i;
                long hash = hash(virtualKey);
                ring.put(hash, worker);
            }
        }
        // 对 taskId 做哈希，顺时针找到最近的节点
        long taskHash = hash(String.valueOf(taskId));
        SortedMap<Long, WorkerInfo> tailMap = ring.tailMap(taskHash);
        Long targetHash = tailMap.isEmpty() ? ring.firstKey() : tailMap.firstKey();
        return ring.get(targetHash);
    }

    /**
     * MD5 哈希取前 8 字节转 long
     */
    private long hash(String key) {
        try {
            MessageDigest md = MessageDigest.getInstance("MD5");
            byte[] digest = md.digest(key.getBytes(StandardCharsets.UTF_8));
            return ((long) (digest[0] & 0xFF) << 56)
                    | ((long) (digest[1] & 0xFF) << 48)
                    | ((long) (digest[2] & 0xFF) << 40)
                    | ((long) (digest[3] & 0xFF) << 32)
                    | ((long) (digest[4] & 0xFF) << 24)
                    | ((long) (digest[5] & 0xFF) << 16)
                    | ((long) (digest[6] & 0xFF) << 8)
                    | (digest[7] & 0xFF);
        } catch (NoSuchAlgorithmException e) {
            // MD5 一定存在，不会走到这里
            return key.hashCode();
        }
    }
}
