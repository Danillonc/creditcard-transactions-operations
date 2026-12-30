package com.creditcard.operations.infrastructure.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "app.ranking")
public record RankingProperties(
        String topic,
        String dltTopic,
        int windowMinutes,
        int maxResults,
        String redisKey,
        int dedupTtlMinutes,
        int maxFutureSkewMinutes,
        int punctuationIntervalSeconds
) {
}
