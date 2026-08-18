package com.scheduler.worker.annotation;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * Worker 端任务处理器注解
 * 标注在方法上，value 为 handler 名
 * 方法签名要求：参数必须是单个 JobContext，返回值 String 或 void
 */
@Target(ElementType.METHOD)
@Retention(RetentionPolicy.RUNTIME)
public @interface SchedulerTask {
    String value();
}
