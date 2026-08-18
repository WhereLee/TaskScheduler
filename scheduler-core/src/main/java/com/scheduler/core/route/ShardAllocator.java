package com.scheduler.core.route;

import java.util.ArrayList;
import java.util.List;

/**
 * 分片分配器
 * shard i 分配给 workers.get(i % workers.size())
 */
public class ShardAllocator {

    /**
     * 为指定 Worker 计算其负责的分片集合
     *
     * @param workerIndex Worker 在列表中的索引
     * @param shardCount  总分片数
     * @param workerCount 总 Worker 数
     * @return 该 Worker 负责的分片索引列表
     */
    public static List<Integer> allocate(int workerIndex, int shardCount, int workerCount) {
        List<Integer> shards = new ArrayList<>();
        if (workerCount <= 0) return shards;
        for (int i = 0; i < shardCount; i++) {
            if (i % workerCount == workerIndex) {
                shards.add(i);
            }
        }
        return shards;
    }
}
