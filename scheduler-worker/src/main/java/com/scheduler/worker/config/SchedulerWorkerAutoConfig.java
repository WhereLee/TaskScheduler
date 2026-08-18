package com.scheduler.worker.config;

import com.scheduler.worker.callback.CallbackClient;
import com.scheduler.worker.controller.TriggerController;
import com.scheduler.worker.core.HandlerScanner;
import com.scheduler.worker.core.WorkerExecutor;
import com.scheduler.worker.core.WorkerExecutor.MethodInvoker;
import com.scheduler.worker.heartbeat.HeartbeatService;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.ApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.http.client.SimpleClientHttpRequestFactory;
import org.springframework.web.client.RestTemplate;

import java.util.Map;

/**
 * Worker SDK 自动装配
 * 读取 scheduler.worker.* 配置，装配所有组件
 */
@Configuration
public class SchedulerWorkerAutoConfig {

    @Bean
    public RestTemplate workerRestTemplate() {
        // 显式设置超时：回调调度中心不可用时，Worker 执行线程不能无限挂起
        SimpleClientHttpRequestFactory factory = new SimpleClientHttpRequestFactory();
        factory.setConnectTimeout(2000);
        factory.setReadTimeout(5000);
        return new RestTemplate(factory);
    }

    @Bean
    public HandlerScanner handlerScanner(ApplicationContext applicationContext) {
        return new HandlerScanner(applicationContext);
    }

    @Bean
    public CallbackClient callbackClient(RestTemplate workerRestTemplate,
                                          @Value("${scheduler.worker.scheduler-address}") String schedulerAddress,
                                          @Value("${scheduler.worker.internal-key}") String internalKey) {
        return new CallbackClient(workerRestTemplate, schedulerAddress, internalKey);
    }

    @Bean
    public HeartbeatService heartbeatService(StringRedisTemplate redis,
                                              @Value("${scheduler.worker.app-name}") String appName,
                                              @Value("${scheduler.worker.port}") int port,
                                              @Value("${scheduler.worker.heartbeat-interval:10}") int heartbeatInterval) {
        return new HeartbeatService(redis, appName, port, heartbeatInterval);
    }

    @Bean
    public WorkerExecutor workerExecutor(HandlerScanner handlerScanner,
                                          CallbackClient callbackClient,
                                          StringRedisTemplate redis,
                                          HeartbeatService heartbeatService,
                                          @Value("${scheduler.worker.pool-core:4}") int poolCore,
                                          @Value("${scheduler.worker.pool-max:8}") int poolMax,
                                          @Value("${scheduler.worker.queue-capacity:100}") int queueCapacity,
                                          @Value("${scheduler.worker.block-strategy:SERIAL}") String blockStrategy) {
        Map<String, MethodInvoker> handlers = handlerScanner.scan();
        return new WorkerExecutor(poolCore, poolMax, queueCapacity,
                handlers, callbackClient, redis, heartbeatService.getWorkerId(), blockStrategy);
    }

    @Bean
    public TriggerController triggerController(WorkerExecutor workerExecutor,
                                                @Value("${scheduler.worker.internal-key}") String internalKey) {
        return new TriggerController(workerExecutor, internalKey);
    }
}
