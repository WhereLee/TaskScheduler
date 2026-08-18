package com.scheduler.worker.heartbeat;

import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.StringRedisTemplate;

import java.net.InetAddress;
import java.time.Duration;
import java.time.LocalDateTime;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Worker 心跳服务
 * 每 10 秒：HSET sched:worker:{id} + EXPIRE 30 + SADD sched:workers {id}
 * 应用关闭时清理注册信息
 */
@Slf4j
public class HeartbeatService {

    private final StringRedisTemplate redis;
    private final String workerId;
    private final String appName;
    private final int port;
    private final int heartbeatInterval;
    private ScheduledExecutorService scheduler;

    public HeartbeatService(StringRedisTemplate redis, String appName, int port, int heartbeatInterval) {
        this.redis = redis;
        this.appName = appName;
        this.port = port;
        this.heartbeatInterval = heartbeatInterval;
        this.workerId = generateWorkerId(appName, port);
    }

    @PostConstruct
    public void start() {
        // 立即注册一次
        heartbeat();
        // 启动定时心跳
        scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "worker-heartbeat");
            t.setDaemon(true);
            return t;
        });
        scheduler.scheduleAtFixedRate(this::heartbeat, heartbeatInterval, heartbeatInterval, TimeUnit.SECONDS);
        log.info("Worker 心跳服务启动: workerId={}, interval={}s", workerId, heartbeatInterval);
    }

    @PreDestroy
    public void stop() {
        if (scheduler != null) {
            scheduler.shutdown();
        }
        // 注销：删除注册信息
        try {
            redis.delete("sched:worker:" + workerId);
            redis.opsForSet().remove("sched:workers", workerId);
            log.info("Worker 注销: workerId={}", workerId);
        } catch (Exception e) {
            log.warn("Worker 注销失败: {}", e.getMessage());
        }
    }

    private void heartbeat() {
        try {
            String key = "sched:worker:" + workerId;
            InetAddress addr = InetAddress.getLocalHost();
            String ip = addr.getHostAddress();

            redis.opsForHash().put(key, "ip", ip);
            redis.opsForHash().put(key, "port", String.valueOf(port));
            redis.opsForHash().put(key, "appName", appName);
            // startAt 仅在首次注册时写入（putIfAbsent），后续心跳不覆盖，保留真实启动时间
            redis.opsForHash().putIfAbsent(key, "startAt", LocalDateTime.now().toString());
            // runningCount 由 WorkerExecutor 管理，这里不覆盖
            redis.expire(key, Duration.ofSeconds(30));
            redis.opsForSet().add("sched:workers", workerId);
        } catch (Exception e) {
            log.warn("心跳发送失败: {}", e.getMessage());
        }
    }

    public String getWorkerId() {
        return workerId;
    }

    /**
     * workerId 生成规则：{appName}-{ip}-{port}
     */
    public static String generateWorkerId(String appName, int port) {
        try {
            String ip = InetAddress.getLocalHost().getHostAddress();
            return appName + "-" + ip + "-" + port;
        } catch (Exception e) {
            return appName + "-unknown-" + port;
        }
    }
}
