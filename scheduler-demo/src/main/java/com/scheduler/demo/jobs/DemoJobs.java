package com.scheduler.demo.jobs;

import com.scheduler.common.model.JobContext;
import com.scheduler.worker.annotation.SchedulerTask;
import org.springframework.stereotype.Component;

import java.net.InetAddress;
import java.time.LocalDateTime;

/**
 * 演示用任务处理器
 */
@Component
public class DemoJobs {

    @SchedulerTask("helloJob")
    public String hello(JobContext ctx) {
        return "hello from " + getWorkerInfo() + " at " + LocalDateTime.now()
                + ", params=" + ctx.taskParams();
    }

    @SchedulerTask("slowJob")
    public String slow(JobContext ctx) throws InterruptedException {
        int seconds = 2;
        if (ctx.taskParams() != null && !ctx.taskParams().isBlank()) {
            try {
                seconds = Integer.parseInt(ctx.taskParams());
            } catch (NumberFormatException ignored) {
            }
        }
        long start = System.currentTimeMillis();
        Thread.sleep(seconds * 1000L);
        return "slowJob executed in " + (System.currentTimeMillis() - start) + "ms on " + getWorkerInfo();
    }

    @SchedulerTask("failJob")
    public String fail(JobContext ctx) {
        throw new RuntimeException("模拟失败 from " + getWorkerInfo());
    }

    @SchedulerTask("ipJob")
    public String ip(JobContext ctx) {
        return "ip=" + getWorkerInfo() + ", time=" + LocalDateTime.now();
    }

    @SchedulerTask("shardingDemoJob")
    public String sharding(JobContext ctx) {
        int count = 0;
        for (int i = 0; i < 100; i++) {
            if (i % ctx.shardTotal() == ctx.shardIndex()) count++;
        }
        return String.format("worker=%s shard=%d/%d 处理了 %d 条",
                getWorkerInfo(), ctx.shardIndex(), ctx.shardTotal(), count);
    }

    private String getWorkerInfo() {
        try {
            InetAddress addr = InetAddress.getLocalHost();
            return addr.getHostAddress() + ":" + System.getProperty("server.port", "unknown");
        } catch (Exception e) {
            return "unknown";
        }
    }
}
