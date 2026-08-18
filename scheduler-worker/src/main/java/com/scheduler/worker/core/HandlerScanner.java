package com.scheduler.worker.core;

import com.scheduler.common.model.JobContext;
import com.scheduler.worker.annotation.SchedulerTask;
import lombok.extern.slf4j.Slf4j;
import org.springframework.aop.framework.AopProxyUtils;
import org.springframework.context.ApplicationContext;

import java.lang.reflect.Method;
import java.util.HashMap;
import java.util.Map;

/**
 * 启动时扫描所有 Spring Bean 中带 @SchedulerTask 的方法
 * 注册到 Map<String, MethodInvoker>
 */
@Slf4j
public class HandlerScanner {

    private final ApplicationContext applicationContext;

    public HandlerScanner(ApplicationContext applicationContext) {
        this.applicationContext = applicationContext;
    }

    /**
     * 扫描并返回 handler Map
     */
    public Map<String, WorkerExecutor.MethodInvoker> scan() {
        Map<String, WorkerExecutor.MethodInvoker> handlers = new HashMap<>();
        String[] beanNames = applicationContext.getBeanDefinitionNames();

        for (String beanName : beanNames) {
            Object bean;
            try {
                bean = applicationContext.getBean(beanName);
            } catch (Exception e) {
                continue;
            }
            // 获取目标类（处理 AOP 代理）
            Class<?> targetClass = AopProxyUtils.ultimateTargetClass(bean);
            Method[] methods = targetClass.getDeclaredMethods();

            for (Method method : methods) {
                SchedulerTask annotation = method.getAnnotation(SchedulerTask.class);
                if (annotation == null) continue;

                // 校验方法签名：参数必须是单个 JobContext
                Class<?>[] paramTypes = method.getParameterTypes();
                if (paramTypes.length != 1 || !paramTypes[0].equals(JobContext.class)) {
                    log.warn("@SchedulerTask 方法签名错误：{}.{}，参数必须是单个 JobContext",
                            targetClass.getSimpleName(), method.getName());
                    continue;
                }
                // 校验返回值：String 或 void
                Class<?> returnType = method.getReturnType();
                if (!returnType.equals(String.class) && !returnType.equals(void.class)) {
                    log.warn("@SchedulerTask 方法签名错误：{}.{}，返回值必须是 String 或 void",
                            targetClass.getSimpleName(), method.getName());
                    continue;
                }

                method.setAccessible(true);
                String handlerName = annotation.value();
                handlers.put(handlerName, new WorkerExecutor.MethodInvoker(bean, method));
                log.info("扫描到 handler: {} -> {}.{}", handlerName, targetClass.getSimpleName(), method.getName());
            }
        }
        return handlers;
    }
}
