package com.scheduler.server.auth;

import com.scheduler.common.model.Result;
import lombok.RequiredArgsConstructor;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.web.bind.annotation.*;

import java.util.Map;

/**
 * 登录 API
 */
@RestController
@RequestMapping("/api/auth")
@RequiredArgsConstructor
public class AuthController {

    private final JwtUtils jwtUtils;

    @Value("${scheduler.auth.username:admin}")
    private String username;

    @Value("${scheduler.auth.password:admin123}")
    private String password;

    @PostMapping("/login")
    public Result<Map<String, String>> login(@RequestBody Map<String, String> body) {
        String u = body.get("username");
        String p = body.get("password");
        if (username.equals(u) && password.equals(p)) {
            String token = jwtUtils.generateToken(u);
            return Result.ok(Map.of("token", token, "username", u));
        }
        return Result.fail(401, "用户名或密码错误");
    }
}
