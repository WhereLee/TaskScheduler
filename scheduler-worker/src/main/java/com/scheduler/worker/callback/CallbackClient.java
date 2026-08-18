package com.scheduler.worker.callback;

import com.scheduler.common.dto.CallbackDTO;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.web.client.RestTemplate;

/**
 * 回调客户端：执行结束后 POST 调度中心
 * 重试 3 次，每次间隔 1s
 */
@Slf4j
public class CallbackClient {

    private final RestTemplate restTemplate;
    private final String schedulerCallbackUrl;
    private final String internalKey;

    public CallbackClient(RestTemplate restTemplate, String schedulerAddress, String internalKey) {
        this.restTemplate = restTemplate;
        this.schedulerCallbackUrl = schedulerAddress + "/api/internal/callback";
        this.internalKey = internalKey;
    }

    /**
     * 上报执行结果，失败重试 3 次
     */
    public void report(CallbackDTO dto) {
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        headers.set("X-Internal-Key", internalKey);
        HttpEntity<CallbackDTO> request = new HttpEntity<>(dto, headers);

        for (int i = 0; i < 3; i++) {
            try {
                restTemplate.postForObject(schedulerCallbackUrl, request, String.class);
                log.debug("回调成功: execLogId={}", dto.getExecLogId());
                return;
            } catch (Exception e) {
                log.warn("回调失败 (第{}次): execLogId={}, error={}", i + 1, dto.getExecLogId(), e.getMessage());
                if (i < 2) {
                    try {
                        Thread.sleep(1000);
                    } catch (InterruptedException ie) {
                        Thread.currentThread().interrupt();
                        return;
                    }
                }
            }
        }
        log.error("回调最终失败: execLogId={}", dto.getExecLogId());
    }
}
