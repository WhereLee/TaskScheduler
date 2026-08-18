package com.scheduler.server.mapper;

import com.baomidou.mybatisplus.core.mapper.BaseMapper;
import com.scheduler.server.entity.SchedExecLog;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Update;

import java.time.LocalDateTime;

/**
 * 执行日志 Mapper
 */
@Mapper
public interface SchedExecLogMapper extends BaseMapper<SchedExecLog> {

    /**
     * 回调结果条件更新（幂等 + 防竞态）：
     * 仅当日志处于 DISPATCHED/RUNNING（非终态）时才写入结果。
     * 影响行数 0 表示已被其他回调/兜底扫描处理，直接忽略即可防重复回调覆盖）。
     */
    @Update("UPDATE sched_exec_log SET status=#{status}, start_time=#{startTime}, end_time=#{endTime}, " +
            "error_msg=#{errorMsg}, exec_log=#{execLog} " +
            "WHERE id=#{id} AND status IN ('DISPATCHED','RUNNING')")
    int updateResultIfPending(@Param("id") long id,
                              @Param("status") String status,
                              @Param("startTime") LocalDateTime startTime,
                              @Param("endTime") LocalDateTime endTime,
                              @Param("errorMsg") String errorMsg,
                              @Param("execLog") String execLog);

    /**
     * 条件状态流转（终态保护）：仅当非 SUCCESS/DEAD 终态时才允许写入。
     * end_time/error_msg 传非 null 时选择性更新。
     * 影响行数 0 = 已被更快的回调置为终态（如分发判定失败但 Worker 实际已成功），
     * 调用方必须放弃后续重试/死信编排，防止覆盖成功结果、重复执行。
     */
    @Update("UPDATE sched_exec_log SET status=#{status}, " +
            "end_time=IFNULL(#{endTime}, end_time), error_msg=IFNULL(#{errorMsg}, error_msg) " +
            "WHERE id=#{id} AND status NOT IN ('SUCCESS','DEAD')")
    int updateStatusIfNotTerminal(@Param("id") long id,
                                  @Param("status") String status,
                                  @Param("endTime") LocalDateTime endTime,
                                  @Param("errorMsg") String errorMsg);

    /**
     * 条件状态流转（精确匹配版）：仅当前状态等于 expectedStatus 时才流转。
     * 用于重试消费 RETRY_WAITING → DISPATCHED 的原子抢占，防止重复分发。
     */
    @Update("UPDATE sched_exec_log SET status=#{newStatus}, dispatch_time=#{dispatchTime}, retry_round=#{retryRound} " +
            "WHERE id=#{id} AND status=#{expectedStatus}")
    int updateStatusIfMatch(@Param("id") long id,
                            @Param("expectedStatus") String expectedStatus,
                            @Param("newStatus") String newStatus,
                            @Param("dispatchTime") LocalDateTime dispatchTime,
                            @Param("retryRound") int retryRound);
}
