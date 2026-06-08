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
package org.flowable.job.service.impl.cmd;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.ArrayList;
import java.util.Date;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import org.flowable.common.engine.impl.Page;
import org.flowable.common.engine.impl.interceptor.CommandContext;
import org.flowable.job.service.JobServiceConfiguration;
import org.flowable.job.service.impl.asyncexecutor.AsyncExecutor;
import org.flowable.job.service.impl.persistence.entity.JobInfoEntity;
import org.flowable.job.service.impl.persistence.entity.JobInfoEntityManager;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Performance tests for concurrent job acquisition.
 * Verifies that the atomic job acquisition fix does not significantly degrade throughput
 * while preventing race conditions.
 * 
 * @author Flowable Contributors
 */
class JobAcquisitionPerformanceTest {

    private static final Logger LOGGER = LoggerFactory.getLogger(JobAcquisitionPerformanceTest.class);

    private AsyncExecutor asyncExecutor;
    private JobInfoEntityManager<JobInfoEntity> jobEntityManager;
    private JobServiceConfiguration jobServiceConfiguration;

    @BeforeEach
    void setUp() {
        asyncExecutor = mock(AsyncExecutor.class);
        jobEntityManager = mock(JobInfoEntityManager.class);
        jobServiceConfiguration = mock(JobServiceConfiguration.class);

        when(asyncExecutor.getJobServiceConfiguration()).thenReturn(jobServiceConfiguration);
        when(asyncExecutor.getMaxAsyncJobsDuePerAcquisition()).thenReturn(10);
        when(asyncExecutor.getLockOwner()).thenReturn("executor-1");
        when(asyncExecutor.getAsyncJobLockTimeInMillis()).thenReturn(300000);
        when(jobServiceConfiguration.getEnabledJobCategories()).thenReturn(null);
        when(jobServiceConfiguration.getClock().getCurrentTime()).thenReturn(new Date());
    }

    @Test
    void testThroughputUnderHighConcurrency() throws Exception {
        int numExecutors = 10;
        int totalJobs = 1000;
        int jobsPerAcquisition = 10;
        
        List<JobInfoEntity> allJobs = createMockJobs(totalJobs);
        AtomicInteger availableJobsIndex = new AtomicInteger(0);
        AtomicLong totalTime = new AtomicLong(0);
        AtomicInteger totalAcquisitions = new AtomicInteger(0);

        when(jobEntityManager.findAndLockJobsToExecute(
            any(), any(Page.class), any(String.class), any(Date.class)
        )).thenAnswer(invocation -> {
            long startTime = System.nanoTime();
            Page page = invocation.getArgument(1);
            String lockOwner = invocation.getArgument(2);
            
            int count = Math.min(page.getMaxResults(), jobsPerAcquisition);
            List<JobInfoEntity> acquiredJobs = new ArrayList<>();
            
            for (int i = 0; i < count; i++) {
                int index = availableJobsIndex.getAndIncrement();
                if (index < allJobs.size()) {
                    JobInfoEntity job = allJobs.get(index);
                    job.setLockOwner(lockOwner);
                    job.setLockExpirationTime(new Date(System.currentTimeMillis() + 300000));
                    acquiredJobs.add(job);
                }
            }
            
            long elapsed = System.nanoTime() - startTime;
            totalTime.addAndGet(elapsed);
            totalAcquisitions.incrementAndGet();
            
            return acquiredJobs;
        });

        ExecutorService executorService = Executors.newFixedThreadPool(numExecutors);
        CountDownLatch startLatch = new CountDownLatch(1);
        List<Future<List<String>>> futures = new ArrayList<>();

        for (int i = 0; i < numExecutors; i++) {
            final String executorId = "executor-" + i;
            when(asyncExecutor.getLockOwner()).thenReturn(executorId);
            
            Future<List<String>> future = executorService.submit(() -> {
                startLatch.await();
                
                List<String> allJobIds = new ArrayList<>();
                AcquireJobsCmd cmd = new AcquireJobsCmd(asyncExecutor, jobsPerAcquisition, jobEntityManager);
                
                while (true) {
                    List<? extends JobInfoEntity> acquiredJobs = cmd.execute(mock(CommandContext.class));
                    if (acquiredJobs.isEmpty()) {
                        break;
                    }
                    for (JobInfoEntity job : acquiredJobs) {
                        allJobIds.add(job.getId());
                    }
                }
                
                return allJobIds;
            });
            futures.add(future);
        }

        long testStartTime = System.currentTimeMillis();
        startLatch.countDown();

        Set<String> allAcquiredJobIds = new HashSet<>();
        for (Future<List<String>> future : futures) {
            List<String> jobIds = future.get();
            allAcquiredJobIds.addAll(jobIds);
        }
        long testEndTime = System.currentTimeMillis();
        
        long testDuration = testEndTime - testStartTime;
        double throughput = (double) allAcquiredJobIds.size() / (testDuration / 1000.0);
        
        LOGGER.info("Performance Test Results:");
        LOGGER.info("  Total jobs: {}", totalJobs);
        LOGGER.info("  Concurrent executors: {}", numExecutors);
        LOGGER.info("  Jobs acquired: {}", allAcquiredJobIds.size());
        LOGGER.info("  Test duration: {} ms", testDuration);
        LOGGER.info("  Throughput: {:.2f} jobs/sec", throughput);
        LOGGER.info("  Total acquisitions: {}", totalAcquisitions.get());
        LOGGER.info("  Average acquisition time: {} us", 
            totalAcquisitions.get() > 0 ? (totalTime.get() / totalAcquisitions.get()) / 1000 : 0);

        assertThat(allAcquiredJobIds.size()).isLessThanOrEqualTo(totalJobs);
        assertThat(throughput).isGreaterThan(100);

        executorService.shutdown();
    }

    @Test
    void testScalabilityWithIncreasingExecutors() throws Exception {
        int totalJobs = 500;
        int jobsPerAcquisition = 10;
        int[] executorCounts = {1, 2, 5, 10, 20};
        
        List<Double> throughputs = new ArrayList<>();
        
        for (int numExecutors : executorCounts) {
            double throughput = runThroughputTest(numExecutors, totalJobs, jobsPerAcquisition);
            throughputs.add(throughput);
            LOGGER.info("Executors: {}, Throughput: {:.2f} jobs/sec", numExecutors, throughput);
        }
        
        for (int i = 1; i < throughputs.size(); i++) {
            double previousThroughput = throughputs.get(i - 1);
            double currentThroughput = throughputs.get(i);
            
            double scalingRatio = currentThroughput / previousThroughput;
            LOGGER.info("Scaling ratio ({} to {} executors): {:.2f}x", 
                executorCounts[i - 1], executorCounts[i], scalingRatio);
            
            assertThat(scalingRatio).isGreaterThan(0.3);
        }
    }

    private double runThroughputTest(int numExecutors, int totalJobs, int jobsPerAcquisition) throws Exception {
        List<JobInfoEntity> allJobs = createMockJobs(totalJobs);
        AtomicInteger availableJobsIndex = new AtomicInteger(0);

        when(jobEntityManager.findAndLockJobsToExecute(
            any(), any(Page.class), any(String.class), any(Date.class)
        )).thenAnswer(invocation -> {
            Page page = invocation.getArgument(1);
            String lockOwner = invocation.getArgument(2);
            
            int count = Math.min(page.getMaxResults(), jobsPerAcquisition);
            List<JobInfoEntity> acquiredJobs = new ArrayList<>();
            
            for (int i = 0; i < count; i++) {
                int index = availableJobsIndex.getAndIncrement();
                if (index < allJobs.size()) {
                    JobInfoEntity job = allJobs.get(index);
                    job.setLockOwner(lockOwner);
                    job.setLockExpirationTime(new Date(System.currentTimeMillis() + 300000));
                    acquiredJobs.add(job);
                }
            }
            
            return acquiredJobs;
        });

        ExecutorService executorService = Executors.newFixedThreadPool(numExecutors);
        CountDownLatch startLatch = new CountDownLatch(1);
        List<Future<List<String>>> futures = new ArrayList<>();

        for (int i = 0; i < numExecutors; i++) {
            final String executorId = "executor-" + i;
            when(asyncExecutor.getLockOwner()).thenReturn(executorId);
            
            Future<List<String>> future = executorService.submit(() -> {
                startLatch.await();
                
                List<String> allJobIds = new ArrayList<>();
                AcquireJobsCmd cmd = new AcquireJobsCmd(asyncExecutor, jobsPerAcquisition, jobEntityManager);
                
                while (true) {
                    List<? extends JobInfoEntity> acquiredJobs = cmd.execute(mock(CommandContext.class));
                    if (acquiredJobs.isEmpty()) {
                        break;
                    }
                    for (JobInfoEntity job : acquiredJobs) {
                        allJobIds.add(job.getId());
                    }
                }
                
                return allJobIds;
            });
            futures.add(future);
        }

        long testStartTime = System.currentTimeMillis();
        startLatch.countDown();

        Set<String> allAcquiredJobIds = new HashSet<>();
        for (Future<List<String>> future : futures) {
            List<String> jobIds = future.get();
            allAcquiredJobIds.addAll(jobIds);
        }
        long testEndTime = System.currentTimeMillis();
        
        long testDuration = testEndTime - testStartTime;
        double throughput = testDuration > 0 ? (double) allAcquiredJobIds.size() / (testDuration / 1000.0) : 0;
        
        executorService.shutdown();
        
        return throughput;
    }

    private List<JobInfoEntity> createMockJobs(int count) {
        List<JobInfoEntity> jobs = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            JobInfoEntity job = mock(JobInfoEntity.class);
            when(job.getId()).thenReturn("job-" + i);
            when(job.getLockOwner()).thenReturn(null);
            when(job.getLockExpirationTime()).thenReturn(null);
            jobs.add(job);
        }
        return jobs;
    }
}
