package com.scheduler.core.spi;

import com.scheduler.common.model.JobContext;

/**
 * 任务处理器接口
 * Worker 端实现此接口来处理具体任务逻辑
 */
public interface JobHandler {

    /**
     * 执行任务
     *
     * @param ctx 任务上下文
     * @return 执行日志文本（可 null）
     * @throws Exception 业务异常
     */
    String execute(JobContext ctx) throws Exception;
}
