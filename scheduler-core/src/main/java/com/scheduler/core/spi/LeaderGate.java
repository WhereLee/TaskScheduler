package com.scheduler.core.spi;

/**
 * Leader 门禁接口
 * Phase 4 实现真正的 Leader 选举；本阶段默认实现返回 true（单机模式）
 */
public interface LeaderGate {
    boolean isLeader();
}
