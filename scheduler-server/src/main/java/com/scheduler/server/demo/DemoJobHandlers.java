package com.scheduler.server.demo;

import com.scheduler.common.model.JobContext;
import com.scheduler.core.registry.HandlerRegistry;
import com.scheduler.core.spi.JobHandler;
import org.springframework.context.annotation.Configuration;

import java.time.LocalDateTime;

/**
 * 演示用 JobHandler 注册
 * 注册 3 个 demo handler：helloJob / slowJob / failJob
 */
@Configuration
public class DemoJobHandlers {

    public DemoJobHandlers(HandlerRegistry registry) {
        // helloJob：打印参数，返回执行信息，耗时约 10ms
        registry.register("helloJob", new JobHandler() {
            @Override
            public String execute(JobContext ctx) throws Exception {
                return "hello executed at " + LocalDateTime.now()
                        + ", params=" + ctx.taskParams();
            }
        });

        // slowJob：sleep 参数中的秒数（默认 2），返回执行耗时
        registry.register("slowJob", new JobHandler() {
            @Override
            public String execute(JobContext ctx) throws Exception {
                int seconds = 2;
                if (ctx.taskParams() != null && !ctx.taskParams().isBlank()) {
                    try {
                        seconds = Integer.parseInt(ctx.taskParams());
                    } catch (NumberFormatException ignored) {
                    }
                }
                long start = System.currentTimeMillis();
                Thread.sleep(seconds * 1000L);
                return "slowJob executed in " + (System.currentTimeMillis() - start) + "ms";
            }
        });

        // failJob：直接抛异常，模拟失败
        registry.register("failJob", new JobHandler() {
            @Override
            public String execute(JobContext ctx) throws Exception {
                throw new RuntimeException("模拟失败");
            }
        });
    }
}
