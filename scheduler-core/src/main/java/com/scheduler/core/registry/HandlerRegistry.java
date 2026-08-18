package com.scheduler.core.registry;

import com.scheduler.core.spi.JobHandler;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * JobHandler 注册表
 * Phase 1 通过 Configuration 手动注册，Phase 2 改为注解扫描
 */
@Slf4j
@Component
public class HandlerRegistry {

    private final Map<String, JobHandler> handlers = new ConcurrentHashMap<>();

    /**
     * 注册 handler，重复注册则覆盖并打印警告
     */
    public void register(String name, JobHandler handler) {
        if (handlers.containsKey(name)) {
            log.warn("handler '{}' 已存在，将被覆盖", name);
        }
        handlers.put(name, handler);
        log.info("注册 handler: {}", name);
    }

    /**
     * 根据名称查找 handler，不存在返回 null
     */
    public JobHandler get(String name) {
        return handlers.get(name);
    }
}
