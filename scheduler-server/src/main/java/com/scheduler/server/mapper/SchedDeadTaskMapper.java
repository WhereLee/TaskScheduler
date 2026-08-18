package com.scheduler.server.mapper;

import com.baomidou.mybatisplus.core.mapper.BaseMapper;
import com.scheduler.server.entity.SchedDeadTask;
import org.apache.ibatis.annotations.Mapper;

@Mapper
public interface SchedDeadTaskMapper extends BaseMapper<SchedDeadTask> {
}
