package com.scheduler.server.config;

import com.scheduler.core.dispatch.TaskDispatchTarget;
import com.scheduler.core.route.RouteStrategyFactory;
import com.scheduler.core.spi.LeaderGate;
import com.scheduler.core.spi.ExecLogRecorder;
import com.scheduler.core.spi.TaskLoader;
import com.scheduler.core.trigger.TriggerScanner;
import jakarta.annotation.PreDestroy;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.client.SimpleClientHttpRequestFactory;
import org.springframework.web.client.RestTemplate;

import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * 调度引擎装配配置
 * Phase 2：装配 TriggerScanner / RouteStrategyFactory / RestTemplate
 */
@Configuration
public class SchedulerConfig {

    private ScheduledExecutorService scannerScheduler;

    @Bean
    public RestTemplate restTemplate() {
        // 必须显式设置超时：默认 SimpleClientHttpRequestFactory 无连接/读取超时，
        // 调度线程同步分发时一个无响应的 Worker 会挂死整个调度器
        SimpleClientHttpRequestFactory factory = new SimpleClientHttpRequestFactory();
        factory.setConnectTimeout(2000);
        factory.setReadTimeout(5000);
        return new RestTemplate(factory);
    }

    @Bean
    public RouteStrategyFactory routeStrategyFactory() {
        return new RouteStrategyFactory();
    }

    @Bean
    public TriggerScanner triggerScanner(TaskLoader taskLoader, ExecLogRecorder execLogRecorder,
                                         TaskDispatchTarget dispatchTarget, LeaderGate leaderGate) {
        TriggerScanner scanner = new TriggerScanner(taskLoader, execLogRecorder, dispatchTarget, leaderGate);
        this.scannerScheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "sched-scanner");
            t.setDaemon(true);
            return t;
        });
        scannerScheduler.scheduleAtFixedRate(scanner::tick, 1, 1, TimeUnit.SECONDS);
        return scanner;
    }

    @PreDestroy
    public void destroy() {
        if (scannerScheduler != null) {
            scannerScheduler.shutdown();
        }
    }
}
