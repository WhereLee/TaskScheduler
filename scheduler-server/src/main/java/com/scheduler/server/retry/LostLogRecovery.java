package com.scheduler.server.retry;

import com.scheduler.server.entity.SchedExecLog;
import com.scheduler.server.entity.SchedTask;
import com.scheduler.server.mapper.SchedExecLogMapper;
import com.scheduler.server.mapper.SchedTaskMapper;
import jakarta.annotation.PostConstruct;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.LocalDateTime;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

/**
 * 调度中心启动时的兜底扫描
 * 扫描 DISPATCHED 超过 10 分钟的记录（worker 回调丢失/调度中心重启期间错过回调）
 * 主动调 RetryOrchestrator.onFailure 重新编排
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class LostLogRecovery {

    private final SchedExecLogMapper execLogMapper;
    private final SchedTaskMapper taskMapper;
    private final RetryOrchestrator retryOrchestrator;

    @PostConstruct
    public void init() {
        // 启动后延迟 10 秒执行一次兜底扫描
        Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "lost-log-recovery");
            t.setDaemon(true);
            return t;
        }).schedule(this::recover, 10, TimeUnit.SECONDS);
    }

    /**
     * 每 10 分钟扫描一次悬挂日志
     */
    @Scheduled(fixedDelay = 600000)
    public void recover() {
        try {
            LocalDateTime threshold = LocalDateTime.now().minusMinutes(10);
            // 查询 DISPATCHED 超过 10 分钟的记录
            var wrapper = new com.baomidou.mybatisplus.core.conditions.query.LambdaQueryWrapper<SchedExecLog>()
                    .eq(SchedExecLog::getStatus, "DISPATCHED")
                    .lt(SchedExecLog::getDispatchTime, threshold);
            List<SchedExecLog> lostLogs = execLogMapper.selectList(wrapper);

            if (lostLogs.isEmpty()) {
                log.info("兜底扫描：无悬挂日志");
                return;
            }

            log.warn("兜底扫描：发现 {} 条悬挂日志，开始重试编排", lostLogs.size());
            for (SchedExecLog log_ : lostLogs) {
                try {
                    retryOrchestrator.onFailure(log_);
                } catch (Exception e) {
                    log.error("兜底处理日志 {} 失败: {}", log_.getId(), e.getMessage());
                }
            }
        } catch (Exception e) {
            log.error("兜底扫描异常: {}", e.getMessage(), e);
        }
    }
}
