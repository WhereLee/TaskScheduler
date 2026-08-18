package com.scheduler.core.route;

import java.util.EnumMap;
import java.util.Map;

/**
 * 路由策略工厂：按 route_strategy 字段分发（策略模式）
 */
public class RouteStrategyFactory {

    public enum StrategyType {
        ROUND_ROBIN,
        RANDOM,
        CONSISTENT_HASH,
        FAILOVER,
        LEAST_ACTIVE
    }

    private final Map<StrategyType, RouteStrategy> strategies = new EnumMap<>(StrategyType.class);

    public RouteStrategyFactory() {
        strategies.put(StrategyType.ROUND_ROBIN, new RoundRobinRoute());
        strategies.put(StrategyType.RANDOM, new RandomRoute());
        strategies.put(StrategyType.CONSISTENT_HASH, new ConsistentHashRoute());
        strategies.put(StrategyType.FAILOVER, new FailoverRoute());
        strategies.put(StrategyType.LEAST_ACTIVE, new LeastActiveRoute());
    }

    /**
     * 获取路由策略，不存在则返回 ROUND_ROBIN
     */
    public RouteStrategy get(String strategyName) {
        try {
            StrategyType type = StrategyType.valueOf(strategyName);
            return strategies.getOrDefault(type, strategies.get(StrategyType.ROUND_ROBIN));
        } catch (IllegalArgumentException e) {
            return strategies.get(StrategyType.ROUND_ROBIN);
        }
    }
}
