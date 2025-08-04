package com.example.cex_arbi_test_task.service;

import lombok.extern.slf4j.Slf4j;
import okhttp3.OkHttpClient;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import java.lang.management.ManagementFactory;
import java.lang.management.ThreadMXBean;
import java.util.concurrent.atomic.AtomicInteger;

@Service
@Slf4j
public class WebSocketMonitorService {

    private final ThreadMXBean threadMXBean = ManagementFactory.getThreadMXBean();
    private final OkHttpClient webSocketClient;
    private final AtomicInteger activeWebSocketCount = new AtomicInteger(0);
    private final AtomicInteger totalWebSocketConnections = new AtomicInteger(0);

    public WebSocketMonitorService(@Qualifier("webSocketClient") OkHttpClient webSocketClient) {
        this.webSocketClient = webSocketClient;
    }

    @Scheduled(fixedRate = 30000) // Каждые 30 секунд
    public void monitorWebSocketConnections() {
        int threadCount = threadMXBean.getThreadCount();
        int peakThreadCount = threadMXBean.getPeakThreadCount();
        int daemonThreadCount = threadMXBean.getDaemonThreadCount();
        
        // Получаем статистику OkHttp
        int dispatcherQueueSize = webSocketClient.dispatcher().queuedCallsCount();
        int runningCalls = webSocketClient.dispatcher().runningCallsCount();
        int maxRequests = webSocketClient.dispatcher().getMaxRequests();
        int maxRequestsPerHost = webSocketClient.dispatcher().getMaxRequestsPerHost();
        
        log.info("=== WebSocket Monitor ===");
        log.info("Threads - Current: {}, Peak: {}, Daemon: {}", 
                threadCount, peakThreadCount, daemonThreadCount);
        log.info("OkHttp - Queue: {}, Running: {}, MaxRequests: {}, MaxPerHost: {}", 
                dispatcherQueueSize, runningCalls, maxRequests, maxRequestsPerHost);
        log.info("WebSocket - Active: {}, Total: {}", 
                activeWebSocketCount.get(), totalWebSocketConnections.get());
        
        // Предупреждения
        if (threadCount > 2000) {
            log.warn("⚠️  Very high thread count: {}", threadCount);
        }
        if (dispatcherQueueSize > 1000) {
            log.warn("⚠️  High dispatcher queue size: {}", dispatcherQueueSize);
        }
        if (runningCalls > 500) {
            log.warn("⚠️  High number of running calls: {}", runningCalls);
        }
    }

    @Scheduled(fixedRate = 300000) // Каждые 5 минут
    public void detailedWebSocketReport() {
        log.info("=== Detailed WebSocket Report ===");
        
        // Подсчет потоков по типам
        long[] threadIds = threadMXBean.getAllThreadIds();
        int websocketThreads = 0;
        int orderbookThreads = 0;
        int pingThreads = 0;
        int otherThreads = 0;
        
        for (long threadId : threadIds) {
            String threadName = threadMXBean.getThreadInfo(threadId).getThreadName();
            if (threadName != null) {
                if (threadName.contains("websocket")) {
                    websocketThreads++;
                } else if (threadName.contains("orderbook")) {
                    orderbookThreads++;
                } else if (threadName.contains("ping")) {
                    pingThreads++;
                } else {
                    otherThreads++;
                }
            }
        }
        
        log.info("Thread breakdown - WebSocket: {}, OrderBook: {}, Ping: {}, Other: {}", 
                websocketThreads, orderbookThreads, pingThreads, otherThreads);
        
        // Статистика соединений
        log.info("Connection pool - Idle: {}, Active: {}", 
                webSocketClient.connectionPool().idleConnectionCount(),
                webSocketClient.connectionPool().connectionCount());
    }

    public void incrementActiveWebSocket() {
        activeWebSocketCount.incrementAndGet();
        totalWebSocketConnections.incrementAndGet();
    }

    public void decrementActiveWebSocket() {
        activeWebSocketCount.decrementAndGet();
    }

    public int getActiveWebSocketCount() {
        return activeWebSocketCount.get();
    }

    public int getTotalWebSocketConnections() {
        return totalWebSocketConnections.get();
    }
} 