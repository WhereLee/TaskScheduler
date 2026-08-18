package com.scheduler.server.mapper;

import com.baomidou.mybatisplus.core.mapper.BaseMapper;
import com.scheduler.server.entity.SchedTask;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;
import org.apache.ibatis.annotations.Update;

import java.time.LocalDateTime;
import java.util.List;

/**
 * 任务定义 Mapper
 * 含自定义 SQL：到期任务查询 + CAS 乐观锁抢占
 */
@Mapper
public interface SchedTaskMapper extends BaseMapper<SchedTask> {

    /**
     * 查询到期任务：启用状态 且 next_trigger_time <= now
     */
    @Select("SELECT * FROM sched_task WHERE status = 1 AND next_trigger_time <= #{now}")
    List<SchedTask> selectDueTasks(@Param("now") LocalDateTime now);

    /**
     * 乐观锁抢占更新下次触发时间
     * WHERE 条件必须带旧的 next_trigger_time，防止并发重复触发
     *
     * @return 影响行数（1=成功，0=被其他实例抢走）
     */
    @Update("UPDATE sched_task SET next_trigger_time = #{newNextTrigger} " +
            "WHERE id = #{taskId} AND next_trigger_time = #{oldNextTrigger}")
    int casUpdateNextTrigger(@Param("taskId") long taskId,
                             @Param("oldNextTrigger") LocalDateTime oldNextTrigger,
                             @Param("newNextTrigger") LocalDateTime newNextTrigger);
}
