package org.entur.kishar.metrics;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class TestPrometheusMetricsService {

    private final PrometheusMetricsService metricsService = new PrometheusMetricsService();

    @AfterEach
    public void tearDown() {
        metricsService.shutdown();
    }

    @Test
    public void scrapeReportsAllEntityCountsWhileTheyAreBeingUpdated() {
        // Other meters make the scrape slow enough to overlap with an update, as in production
        for (int i = 0; i < 300; i++) {
            metricsService.counter("other.metric." + i).increment();
        }
        metricsService.registerTotalGtfsRtEntities(1, 2, 3);

        AtomicBoolean running = new AtomicBoolean(true);
        CompletableFuture<Void> updater = CompletableFuture.runAsync(() -> {
            int count = 0;
            while (running.get()) {
                count++;
                metricsService.registerTotalGtfsRtEntities(count, count, count);
            }
        });

        try {
            for (int i = 0; i < 5_000; i++) {
                String scrape = assertDoesNotThrow(() -> metricsService.scrape());
                for (String dataType : new String[]{"SIRI_ET", "SIRI_VM", "SIRI_SX"}) {
                    assertTrue(scrape.contains(series(dataType)), () -> dataType + " missing from scrape:\n" + scrape);
                }
            }
        } finally {
            running.set(false);
            updater.join();
        }
    }

    @Test
    public void scrapeReportsLatestEntityCounts() {
        metricsService.registerTotalGtfsRtEntities(1, 2, 3);
        metricsService.registerTotalGtfsRtEntities(10, 20, 0);

        String scrape = metricsService.scrape();

        assertTrue(scrape.contains(series("SIRI_ET") + " 10.0\n"), scrape);
        assertTrue(scrape.contains(series("SIRI_VM") + " 20.0\n"), scrape);
        assertTrue(scrape.contains(series("SIRI_SX") + " 0.0\n"), scrape);
    }

    private static String series(String dataType) {
        return "app_kishar_gtfsrt_entitites{dataType=\"" + dataType + "\"}";
    }
}
