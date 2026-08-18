package com.scheduler.core.spi;

import java.time.LocalDateTime;
import java.util.List;

/**
 * 任务查询接口（Phase 1 由 scheduler-server 的 Mapper 实现注入）
 * 为什么用接口：scheduler-core 不依赖 MyBatis-Plus，通过接口解耦数据访问层
 */
public interface TaskLoader {

    /**
     * 查询所有到期任务：status=1 AND next_trigger_time <= now
     */
    List<SchedTaskInfo> selectDueTasks(LocalDateTime now);

    /**
     * 乐观锁抢占更新下次触发时间
     *
     * @param taskId         任务 ID
     * @param oldNextTrigger 当前 next_trigger_time（CAS 旧值）
     * @param newNextTrigger 新的 next_trigger_time
     * @return true 表示抢占成功
     */
    boolean casUpdateNextTrigger(long taskId, LocalDateTime oldNextTrigger, LocalDateTime newNextTrigger);

    /**
     * 精简的任务信息（core 只需要这些字段做调度决策）
     */
    record SchedTaskInfo(
            long id,
            String taskName,
            String taskGroup,
            String jobHandler,
            String triggerType,
            String cronExpr,
            Integer fixedInterval,
            String taskParams,
            int status,
            LocalDateTime nextTriggerTime,
            Integer timeoutSeconds
    ) {
    }
}
