package com.scheduler.worker.callback;

import com.scheduler.common.dto.CallbackDTO;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.web.client.RestTemplate;

import java.util.Arrays;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

/**
 * 回调客户端：执行结束后 POST 调度中心
 *
 * 多实例容错：scheduler-address 支持逗号分隔的多地址（如 http://host-a:9000,http://host-b:9001）。
 * 回调失败时轮换下一个地址重试（共 3 次），并记住最近成功的地址作为首选。
 * 解决单地址指向的调度中心实例宕机后，回调只能依赖 10 分钟兜底扫描恢复的问题。
 */
@Slf4j
public class CallbackClient {

    private final RestTemplate restTemplate;
    private final List<String> callbackUrls;
    private final String internalKey;
    /** 最近一次成功的地址下标（首选地址），故障轮换从这里开始 */
    private final AtomicInteger preferred = new AtomicInteger(0);
    /** 总尝试次数（跨地址轮换） */
    private static final int MAX_ATTEMPTS = 3;

    public CallbackClient(RestTemplate restTemplate, String schedulerAddresses, String internalKey) {
        this.restTemplate = restTemplate;
        this.callbackUrls = Arrays.stream(schedulerAddresses.split(","))
                .map(String::trim)
                .filter(s -> !s.isEmpty())
                .map(addr -> addr + "/api/internal/callback")
                .collect(Collectors.toList());
        if (callbackUrls.isEmpty()) {
            throw new IllegalArgumentException("scheduler.worker.scheduler-address 未配置");
        }
        this.internalKey = internalKey;
    }

    /**
     * 上报执行结果：跨地址轮换重试，共 MAX_ATTEMPTS 次
     */
    public void report(CallbackDTO dto) {
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        headers.set("X-Internal-Key", internalKey);
        HttpEntity<CallbackDTO> request = new HttpEntity<>(dto, headers);

        int n = callbackUrls.size();
        int start = preferred.get() % n;
        for (int attempt = 0; attempt < MAX_ATTEMPTS; attempt++) {
            int idx = (start + attempt) % n;
            String url = callbackUrls.get(idx);
            try {
                restTemplate.postForObject(url, request, String.class);
                preferred.set(idx);
                log.debug("回调成功: execLogId={}, url={}", dto.getExecLogId(), url);
                return;
            } catch (Exception e) {
                log.warn("回调失败 (第{}次, url={}): execLogId={}, error={}",
                        attempt + 1, url, dto.getExecLogId(), e.getMessage());
                if (attempt < MAX_ATTEMPTS - 1) {
                    try {
                        Thread.sleep(500);
                    } catch (InterruptedException ie) {
                        Thread.currentThread().interrupt();
                        return;
                    }
                }
            }
        }
        log.error("回调最终失败（{} 个地址均不可用）: execLogId={}, 等待调度中心兜底扫描恢复",
                n, dto.getExecLogId());
    }
}
