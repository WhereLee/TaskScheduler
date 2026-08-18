package com.scheduler.server.mapper;

import com.baomidou.mybatisplus.core.mapper.BaseMapper;
import com.scheduler.server.entity.SchedExecLog;
import org.apache.ibatis.annotations.Mapper;

/**
 * 执行日志 Mapper
 */
@Mapper
public interface SchedExecLogMapper extends BaseMapper<SchedExecLog> {
}
