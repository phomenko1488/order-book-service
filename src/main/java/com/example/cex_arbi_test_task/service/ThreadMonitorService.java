package com.example.cex_arbi_test_task.service;

import lombok.extern.slf4j.Slf4j;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import java.lang.management.ManagementFactory;
import java.lang.management.ThreadMXBean;

@Service
@Slf4j
public class ThreadMonitorService {

    private final ThreadMXBean threadMXBean = ManagementFactory.getThreadMXBean();

    @Scheduled(fixedRate = 30000) // Каждые 30 секунд
    public void monitorThreads() {
        int threadCount = threadMXBean.getThreadCount();
        int peakThreadCount = threadMXBean.getPeakThreadCount();
        int daemonThreadCount = threadMXBean.getDaemonThreadCount();
        
        log.info("Thread Monitor - Current: {}, Peak: {}, Daemon: {}", 
                threadCount, peakThreadCount, daemonThreadCount);
        
        if (threadCount > 1000) {
            log.warn("High thread count detected: {}", threadCount);
        }
    }

    public void logThreadDump() {
        log.info("=== Thread Dump ===");
        ThreadMXBean tmx = ManagementFactory.getThreadMXBean();
        long[] threadIds = tmx.getAllThreadIds();
        
        for (long threadId : threadIds) {
            Thread.State state = tmx.getThreadInfo(threadId).getThreadState();
            String threadName = tmx.getThreadInfo(threadId).getThreadName();
            log.info("Thread: {} - State: {}", threadName, state);
        }
    }
} 