package com.scheduler.worker.core;

import com.scheduler.common.dto.CallbackDTO;
import com.scheduler.common.dto.TriggerRequest;
import com.scheduler.common.model.JobContext;
import com.scheduler.worker.callback.CallbackClient;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.StringRedisTemplate;

import java.lang.reflect.Method;
import java.time.LocalDateTime;
import java.util.Map;
import java.util.concurrent.*;

/**
 * Worker 执行引擎
 * Phase 3：Future.get(timeout) 超时控制 + 三种阻塞策略
 */
@Slf4j
public class WorkerExecutor {

    private final ThreadPoolExecutor executor;
    private final ExecutorService forkPool; // 独立线程池用于任务实际执行，避免死锁
    private final Map<String, MethodInvoker> handlers;
    private final CallbackClient callbackClient;
    private final StringRedisTemplate redis;
    private final String workerId;

    public WorkerExecutor(int corePoolSize, int maxPoolSize, int queueCapacity,
                          Map<String, MethodInvoker> handlers,
                          CallbackClient callbackClient,
                          StringRedisTemplate redis, String workerId,
                          String blockStrategy) {
        this.handlers = handlers;
        this.callbackClient = callbackClient;
        this.redis = redis;
        this.workerId = workerId;

        // 根据阻塞策略选择队列和拒绝策略
        BlockingQueue<Runnable> queue;
        RejectedExecutionHandler rejectHandler;
        switch (blockStrategy != null ? blockStrategy : "SERIAL") {
            case "DISCARD" -> {
                queue = new LinkedBlockingQueue<>(queueCapacity);
                rejectHandler = (r, e) -> {
                    log.warn("DISCARD 策略：队列满，丢弃任务");
                    // 不抛异常，静默丢弃
                };
            }
            case "COVER_EARLY" -> {
                queue = new LinkedBlockingQueue<>(queueCapacity);
                rejectHandler = (r, e) -> {
                    // 从队列头部 poll 出一个丢弃，再入队
                    Runnable discarded = queue.poll();
                    if (discarded != null) {
                        log.warn("COVER_EARLY 策略：丢弃最早任务");
                    }
                    if (!queue.offer(r)) {
                        log.warn("COVER_EARLY 策略：入队仍失败");
                    }
                };
            }
            default -> {
                // SERIAL：无界队列（容量设为配置值 10 倍）
                queue = new LinkedBlockingQueue<>(queueCapacity * 10);
                rejectHandler = new ThreadPoolExecutor.AbortPolicy();
            }
        }

        this.executor = new ThreadPoolExecutor(
                corePoolSize, maxPoolSize, 60, TimeUnit.SECONDS,
                queue, rejectHandler
        );
        executor.setThreadFactory(r -> {
            Thread t = new Thread(r);
            t.setName("worker-exec-" + t.getId());
            t.setDaemon(true);
            return t;
        });
        // 独立线程池用于任务实际执行，避免 executor 线程被 Future.get() 阻塞导致死锁
        this.forkPool = Executors.newCachedThreadPool(r -> {
            Thread t = new Thread(r);
            t.setName("worker-fork-" + t.getId());
            t.setDaemon(true);
            return t;
        });
    }

    /**
     * 提交任务到线程池执行
     */
    public boolean submit(TriggerRequest request) {
        try {
            executor.execute(() -> executeTask(request));
            return true;
        } catch (RejectedExecutionException e) {
            log.warn("Worker {} 队列满，任务 {} 被拒绝", workerId, request.getTaskId());
            return false;
        }
    }

    private void executeTask(TriggerRequest request) {
        MethodInvoker invoker = handlers.get(request.getJobHandler());
        if (invoker == null) {
            CallbackDTO cb = new CallbackDTO();
            cb.setExecLogId(request.getExecLogId());
            cb.setSuccess(false);
            cb.setErrorMsg("handler not found: " + request.getJobHandler());
            cb.setStartTime(LocalDateTime.now());
            cb.setEndTime(LocalDateTime.now());
            callbackClient.report(cb);
            return;
        }

        // runningCount +1
        try {
            redis.opsForHash().increment("sched:worker:" + workerId, "runningCount", 1);
        } catch (Exception e) {
            log.warn("更新 runningCount 失败: {}", e.getMessage());
        }

        LocalDateTime startTime = LocalDateTime.now();
        String execLogText = null;
        String errorMsg = null;
        boolean success = false;
        boolean timeout = false;

        // Phase 3：用 Future.get(timeout) 实现超时控制
        int timeoutSeconds = request.getTimeoutSeconds() > 0 ? request.getTimeoutSeconds() : 300;
        Future<String> future = forkPool.submit(() -> {
            JobContext ctx = new JobContext(
                    request.getTaskId(), request.getExecLogId(),
                    request.getTaskParams(), request.getShardIndex(),
                    request.getShardTotal(), startTime);
            Object result = invoker.invoke(ctx);
            return result != null ? result.toString() : null;
        });

        try {
            execLogText = future.get(timeoutSeconds, TimeUnit.SECONDS);
            success = true;
        } catch (TimeoutException e) {
            future.cancel(true); // 中断执行线程
            timeout = true;
            errorMsg = "执行超时（>" + timeoutSeconds + "s），已强制中断";
            log.warn("任务 {} 执行超时（{}s）", request.getTaskId(), timeoutSeconds);
        } catch (ExecutionException e) {
            Throwable cause = e.getCause();
            errorMsg = truncate(cause != null ? cause.getMessage() : e.getMessage(), 2048);
            log.error("任务 {} 执行异常: {}", request.getTaskId(), errorMsg);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            errorMsg = "执行被中断";
        } finally {
            try {
                redis.opsForHash().increment("sched:worker:" + workerId, "runningCount", -1);
            } catch (Exception e) {
                log.warn("更新 runningCount 失败: {}", e.getMessage());
            }
        }

        CallbackDTO cb = new CallbackDTO();
        cb.setExecLogId(request.getExecLogId());
        cb.setSuccess(success);
        cb.setStartTime(startTime);
        cb.setEndTime(LocalDateTime.now());
        cb.setErrorMsg(errorMsg);
        cb.setExecLog(truncate(execLogText, 65536));
        callbackClient.report(cb);
    }

    public void shutdown() {
        forkPool.shutdown();
        executor.shutdown();
        try {
            if (!executor.awaitTermination(10, TimeUnit.SECONDS)) {
                executor.shutdownNow();
            }
        } catch (InterruptedException e) {
            executor.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }

    static String truncate(String s, int maxLen) {
        if (s == null) return null;
        return s.length() <= maxLen ? s : s.substring(0, maxLen);
    }

    public record MethodInvoker(Object target, Method method) {
        public Object invoke(JobContext ctx) throws Exception {
            try {
                return method.invoke(target, ctx);
            } catch (java.lang.reflect.InvocationTargetException e) {
                Throwable cause = e.getCause();
                if (cause instanceof Exception ex) throw ex;
                throw new RuntimeException(cause);
            }
        }
    }
}
