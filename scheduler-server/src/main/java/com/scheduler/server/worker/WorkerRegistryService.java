package com.scheduler.server.worker;

import com.scheduler.core.route.RouteStrategy;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;

/**
 * Worker 注册中心服务
 * 维护在线 Worker 列表（从 Redis 读取，5 秒缓存）
 */
@Slf4j
@Component
public class WorkerRegistryService {

    private final StringRedisTemplate redis;

    /** 缓存：volatile + 时间戳，5 秒有效期 */
    private volatile List<RouteStrategy.WorkerInfo> cachedWorkers;
    private volatile long lastRefreshTime = 0;
    private static final long CACHE_TTL_MS = 5000;

    public WorkerRegistryService(StringRedisTemplate redis) {
        this.redis = redis;
    }

    /**
     * 获取在线 Worker 列表（5 秒缓存）
     */
    public List<RouteStrategy.WorkerInfo> listOnlineWorkers() {
        long now = System.currentTimeMillis();
        if (cachedWorkers != null && (now - lastRefreshTime) < CACHE_TTL_MS) {
            return cachedWorkers;
        }
        synchronized (this) {
            if (cachedWorkers != null && (now - lastRefreshTime) < CACHE_TTL_MS) {
                return cachedWorkers;
            }
            List<RouteStrategy.WorkerInfo> workers = doListOnline();
            this.cachedWorkers = workers;
            this.lastRefreshTime = now;
            return workers;
        }
    }

    /**
     * 从 Redis 读取在线 Worker：SMEMBERS → 逐个 HGETALL
     */
    private List<RouteStrategy.WorkerInfo> doListOnline() {
        Set<String> workerIds = redis.opsForSet().members("sched:workers");
        if (workerIds == null || workerIds.isEmpty()) {
            return List.of();
        }

        List<RouteStrategy.WorkerInfo> result = new ArrayList<>();
        for (String workerId : workerIds) {
            String key = "sched:worker:" + workerId;
            try {
                // 检查 key 是否存在（心跳过期则不存在）
                if (!Boolean.TRUE.equals(redis.hasKey(key))) {
                    // 清理离线 workerId
                    redis.opsForSet().remove("sched:workers", workerId);
                    log.info("清理离线 Worker: {}", workerId);
                    continue;
                }
                Map<Object, Object> fields = redis.opsForHash().entries(key);
                if (fields.isEmpty()) {
                    redis.opsForSet().remove("sched:workers", workerId);
                    continue;
                }
                String ip = (String) fields.getOrDefault("ip", "unknown");
                int port = Integer.parseInt((String) fields.getOrDefault("port", "0"));
                String appName = (String) fields.getOrDefault("appName", "unknown");
                int runningCount = Integer.parseInt((String) fields.getOrDefault("runningCount", "0"));
                result.add(new RouteStrategy.WorkerInfo(workerId, ip, port, appName, runningCount));
            } catch (Exception e) {
                log.warn("读取 Worker {} 信息失败: {}", workerId, e.getMessage());
            }
        }
        return result;
    }

    /**
     * 强制刷新缓存
     */
    public void refresh() {
        lastRefreshTime = 0;
        listOnlineWorkers();
    }
}
