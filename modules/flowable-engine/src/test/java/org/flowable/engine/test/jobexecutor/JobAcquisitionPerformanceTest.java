/* Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.flowable.engine.test.jobexecutor;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Date;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import org.flowable.common.engine.impl.interceptor.Command;
import org.flowable.common.engine.impl.interceptor.CommandContext;
import org.flowable.common.engine.impl.interceptor.CommandExecutor;
import org.flowable.engine.impl.cfg.ProcessEngineConfigurationImpl;
import org.flowable.engine.impl.util.CommandContextUtil;
import org.flowable.job.service.JobService;
import org.flowable.job.service.JobServiceConfiguration;
import org.flowable.job.service.impl.asyncexecutor.AsyncExecutor;
import org.flowable.job.service.impl.cmd.AcquireJobsCmd;
import org.flowable.job.service.impl.persistence.entity.JobEntity;
import org.flowable.job.service.impl.persistence.entity.JobInfoEntity;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Performance test for job acquisition to verify that the atomic locking
 * fix does not cause significant throughput degradation.
 *
 * @author Flowable
 */
public class JobAcquisitionPerformanceTest extends JobExecutorTestCase {

    private static final Logger LOGGER = LoggerFactory.getLogger(JobAcquisitionPerformanceTest.class);

    @Test
    void testSingleThreadedJobAcquisitionPerformance() {
        int totalJobs = 10000;
        int batchSize = 100;
        int numberOfBatches = totalJobs / batchSize;

        CommandExecutor commandExecutor = processEngineConfiguration.getCommandExecutor();
        JobServiceConfiguration jobServiceConfiguration = processEngineConfiguration.getJobServiceConfiguration();
        JobService jobService = jobServiceConfiguration.getJobService();
        AsyncExecutor asyncExecutor = processEngineConfiguration.getAsyncExecutor();

        commandExecutor.execute(commandContext -> {
            Date now = new Date();
            for (int i = 0; i < totalJobs; i++) {
                JobEntity job = createTweetMessage("Performance job " + i);
                jobService.scheduleAsyncJob(job);
            }
            return null;
        });

        long startTime = System.currentTimeMillis();
        AtomicInteger totalAcquired = new AtomicInteger(0);

        for (int i = 0; i < numberOfBatches; i++) {
            List<? extends JobInfoEntity> acquiredJobs = commandExecutor.execute(
                new AcquireJobsCmd(asyncExecutor, batchSize, jobServiceConfiguration.getJobEntityManager())
            );
            totalAcquired.addAndGet(acquiredJobs.size());
        }

        long endTime = System.currentTimeMillis();
        long durationMs = endTime - startTime;
        double throughput = (totalAcquired.get() * 1000.0) / durationMs;

        LOGGER.info("Single-threaded performance: {} jobs acquired in {} ms, throughput: {} jobs/sec",
            totalAcquired.get(), durationMs, String.format("%.2f", throughput));

        assertThat(totalAcquired.get()).isEqualTo(totalJobs);

        commandExecutor.execute(commandContext -> {
            for (JobEntity job : (List<JobEntity>) (List<?>) jobServiceConfiguration.getJobEntityManager().findAll()) {
                assertThat(job.getLockOwner()).isNotNull();
                assertThat(job.getLockExpirationTime()).isNotNull();
            }
            return null;
        });

        assertThat(throughput).as("Throughput should be at least 100 jobs/second")
            .isGreaterThan(100.0);
    }

    @Test
    void testMultiThreadedJobAcquisitionPerformance() throws InterruptedException {
        int totalJobs = 5000;
        int numberOfThreads = 8;
        int jobsPerThread = totalJobs / numberOfThreads;

        CommandExecutor commandExecutor = processEngineConfiguration.getCommandExecutor();
        JobServiceConfiguration jobServiceConfiguration = processEngineConfiguration.getJobServiceConfiguration();
        JobService jobService = jobServiceConfiguration.getJobService();
        AsyncExecutor asyncExecutor = processEngineConfiguration.getAsyncExecutor();

        commandExecutor.execute(commandContext -> {
            Date now = new Date();
            for (int i = 0; i < totalJobs; i++) {
                JobEntity job = createTweetMessage("Performance job " + i);
                jobService.scheduleAsyncJob(job);
            }
            return null;
        });

        ExecutorService executorService = Executors.newFixedThreadPool(numberOfThreads);
        CountDownLatch startLatch = new CountDownLatch(1);
        CountDownLatch doneLatch = new CountDownLatch(numberOfThreads);
        AtomicInteger totalAcquired = new AtomicInteger(0);
        List<Long> threadDurations = Collections.synchronizedList(new ArrayList<>());

        for (int t = 0; t < numberOfThreads; t++) {
            executorService.submit(() -> {
                try {
                    startLatch.await();
                    long threadStart = System.currentTimeMillis();
                    List<? extends JobInfoEntity> acquiredJobs = commandExecutor.execute(
                        new AcquireJobsCmd(asyncExecutor, jobsPerThread, jobServiceConfiguration.getJobEntityManager())
                    );
                    totalAcquired.addAndGet(acquiredJobs.size());
                    long threadEnd = System.currentTimeMillis();
                    threadDurations.add(threadEnd - threadStart);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                } finally {
                    doneLatch.countDown();
                }
            });
        }

        long startTime = System.currentTimeMillis();
        startLatch.countDown();
        assertThat(doneLatch.await(60, TimeUnit.SECONDS)).isTrue();
        long totalDurationMs = System.currentTimeMillis() - startTime;
        executorService.shutdown();

        double throughput = (totalAcquired.get() * 1000.0) / totalDurationMs;
        long totalThreadMs = threadDurations.stream().mapToLong(Long::longValue).sum();
        double avgThreadTime = totalThreadMs / numberOfThreads;

        LOGGER.info("Multi-threaded performance ({} threads): {} jobs acquired in {} ms",
            numberOfThreads, totalAcquired.get(), totalDurationMs);
        LOGGER.info("  Total throughput: {} jobs/sec", String.format("%.2f", throughput));
        LOGGER.info("  Average thread acquisition time: {} ms", String.format("%.2f", avgThreadTime));

        assertThat(totalAcquired.get()).isEqualTo(totalJobs);
        assertThat(throughput).as("Throughput should be at least 200 jobs/sec with multiple threads")
            .isGreaterThan(200.0);
    }

    @Test
    void testContentionPerformance() throws InterruptedException {
        int totalJobs = 1000;
        int numberOfThreads = 16;

        CommandExecutor commandExecutor = processEngineConfiguration.getCommandExecutor();
        JobServiceConfiguration jobServiceConfiguration = processEngineConfiguration.getJobServiceConfiguration();
        JobService jobService = jobServiceConfiguration.getJobService();
        AsyncExecutor asyncExecutor = processEngineConfiguration.getAsyncExecutor();

        commandExecutor.execute(commandContext -> {
            Date now = new Date();
            for (int i = 0; i < totalJobs; i++) {
                JobEntity job = createTweetMessage("Contention job " + i);
                jobService.scheduleAsyncJob(job);
            }
            return null;
        });

        ExecutorService executorService = Executors.newFixedThreadPool(numberOfThreads);
        CountDownLatch startLatch = new CountDownLatch(1);
        CountDownLatch doneLatch = new CountDownLatch(numberOfThreads);
        AtomicInteger totalAcquired = new AtomicInteger(0);

        long startTime = System.currentTimeMillis();

        for (int t = 0; t < numberOfThreads; t++) {
            executorService.submit(() -> {
                try {
                    startLatch.await();
                    while (true) {
                        List<? extends JobInfoEntity> acquiredJobs = commandExecutor.execute(
                            new AcquireJobsCmd(asyncExecutor, 100, jobServiceConfiguration.getJobEntityManager())
                        );
                        if (acquiredJobs.isEmpty()) {
                            break;
                        }
                        totalAcquired.addAndGet(acquiredJobs.size());
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                } finally {
                    doneLatch.countDown();
                }
            });
        }

        startLatch.countDown();
        assertThat(doneLatch.await(60, TimeUnit.SECONDS)).isTrue();
        long totalDurationMs = System.currentTimeMillis() - startTime;
        executorService.shutdown();

        double throughput = (totalAcquired.get() * 1000.0) / totalDurationMs;

        LOGGER.info("High contention performance: {} jobs acquired by {} threads in {} ms, throughput: {} jobs/sec",
            totalAcquired.get(), numberOfThreads, totalDurationMs, String.format("%.2f", throughput));

        assertThat(totalAcquired.get()).isEqualTo(totalJobs);
        assertThat(throughput).as("Throughput should still be acceptable under high contention")
            .isGreaterThan(50.0);
    }
}
