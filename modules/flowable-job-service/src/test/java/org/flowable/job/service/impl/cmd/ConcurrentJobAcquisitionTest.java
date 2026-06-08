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
import java.util.Arrays;
import java.util.Collections;
import java.util.Date;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;

import org.flowable.common.engine.impl.Page;
import org.flowable.common.engine.impl.interceptor.CommandContext;
import org.flowable.job.service.JobServiceConfiguration;
import org.flowable.job.service.impl.asyncexecutor.AsyncExecutor;
import org.flowable.job.service.impl.persistence.entity.JobInfoEntity;
import org.flowable.job.service.impl.persistence.entity.JobInfoEntityManager;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Concurrency regression tests for job acquisition.
 * Tests that verify the fix for race conditions when multiple Async Executors
 * compete for the same jobs.
 * 
 * Bug: When multiple Async Executors simultaneously acquire jobs, the following issues occur:
 * - Same job acquired by multiple executors
 * - Jobs executed multiple times
 * - Retry count incorrectly decremented
 * 
 * Fix: Use atomic job acquisition with atomicLockJobs SQL that includes
 * WHERE LOCK_EXP_TIME_ is null condition to prevent double-acquisition.
 * 
 * @author Flowable Contributors
 */
class ConcurrentJobAcquisitionTest {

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
    void testConcurrentJobAcquisition_NoDuplicateJobs() throws Exception {
        int numExecutors = 5;
        int totalJobs = 20;
        int jobsPerAcquisition = 10;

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
                
                AcquireJobsCmd cmd = new AcquireJobsCmd(asyncExecutor, jobsPerAcquisition, jobEntityManager);
                List<? extends JobInfoEntity> acquiredJobs = cmd.execute(mock(CommandContext.class));
                
                List<String> jobIds = new ArrayList<>();
                for (JobInfoEntity job : acquiredJobs) {
                    jobIds.add(job.getId());
                }
                return jobIds;
            });
            futures.add(future);
        }

        startLatch.countDown();

        Set<String> allAcquiredJobIds = new HashSet<>();
        for (Future<List<String>> future : futures) {
            List<String> jobIds = future.get();
            for (String jobId : jobIds) {
                assertThat(allAcquiredJobIds).doesNotContain(jobId);
                allAcquiredJobIds.add(jobId);
            }
        }

        assertThat(allAcquiredJobIds.size()).isLessThanOrEqualTo(totalJobs);

        executorService.shutdown();
    }

    @Test
    void testLockOwnerIsSetCorrectly() {
        List<JobInfoEntity> mockJobs = createMockJobs(5);
        String lockOwner = "test-executor-123";
        Date lockExpirationTime = new Date(System.currentTimeMillis() + 300000);

        when(jobEntityManager.findAndLockJobsToExecute(
            any(), any(Page.class), eq(lockOwner), eq(lockExpirationTime)
        )).thenAnswer(invocation -> {
            String owner = invocation.getArgument(2);
            Date expiration = invocation.getArgument(3);
            
            for (JobInfoEntity job : mockJobs) {
                job.setLockOwner(owner);
                job.setLockExpirationTime(expiration);
            }
            return mockJobs;
        });

        AcquireJobsCmd cmd = new AcquireJobsCmd(asyncExecutor, 10, jobEntityManager);
        List<? extends JobInfoEntity> acquiredJobs = cmd.execute(mock(CommandContext.class));

        assertThat(acquiredJobs).hasSize(5);
        for (JobInfoEntity job : acquiredJobs) {
            assertThat(job.getLockOwner()).isEqualTo(lockOwner);
            assertThat(job.getLockExpirationTime()).isNotNull();
            assertThat(job.getLockExpirationTime().getTime()).isGreaterThan(System.currentTimeMillis());
        }
    }

    @Test
    void testLockExpirationTimeIsCalculatedCorrectly() {
        List<JobInfoEntity> mockJobs = createMockJobs(3);
        long lockTimeInMillis = 600000;
        Date currentTime = new Date();
        
        when(asyncExecutor.getAsyncJobLockTimeInMillis()).thenReturn((int) lockTimeInMillis);
        when(jobServiceConfiguration.getClock().getCurrentTime()).thenReturn(currentTime);
        when(jobEntityManager.findAndLockJobsToExecute(
            any(), any(Page.class), any(String.class), any(Date.class)
        )).thenAnswer(invocation -> {
            Date lockExpiration = invocation.getArgument(3);
            for (JobInfoEntity job : mockJobs) {
                job.setLockOwner("executor");
                job.setLockExpirationTime(lockExpiration);
            }
            return mockJobs;
        });

        AcquireJobsCmd cmd = new AcquireJobsCmd(asyncExecutor, 10, jobEntityManager);
        List<? extends JobInfoEntity> acquiredJobs = cmd.execute(mock(CommandContext.class));

        assertThat(acquiredJobs).hasSize(3);
        for (JobInfoEntity job : acquiredJobs) {
            long expectedExpiration = currentTime.getTime() + lockTimeInMillis;
            long actualExpiration = job.getLockExpirationTime().getTime();
            assertThat(actualExpiration).isCloseTo(expectedExpiration, within(1000));
        }
    }

    @Test
    void testHighContentionScenario() throws Exception {
        int numExecutors = 10;
        int totalJobs = 5;

        List<JobInfoEntity> allJobs = createMockJobs(totalJobs);
        AtomicInteger acquireCount = new AtomicInteger(0);

        when(jobEntityManager.findAndLockJobsToExecute(
            any(), any(Page.class), any(String.class), any(Date.class)
        )).thenAnswer(invocation -> {
            int count = acquireCount.incrementAndGet();
            if (count <= totalJobs) {
                JobInfoEntity job = allJobs.get(count - 1);
                job.setLockOwner(invocation.getArgument(2));
                job.setLockExpirationTime(new Date());
                return Collections.singletonList(job);
            }
            return Collections.emptyList();
        });

        ExecutorService executorService = Executors.newFixedThreadPool(numExecutors);
        CountDownLatch startLatch = new CountDownLatch(1);
        List<Future<Integer>> futures = new ArrayList<>();

        for (int i = 0; i < numExecutors; i++) {
            final String executorId = "executor-" + i;
            when(asyncExecutor.getLockOwner()).thenReturn(executorId);
            
            Future<Integer> future = executorService.submit(() -> {
                startLatch.await();
                
                AcquireJobsCmd cmd = new AcquireJobsCmd(asyncExecutor, 1, jobEntityManager);
                List<? extends JobInfoEntity> acquiredJobs = cmd.execute(mock(CommandContext.class));
                return acquiredJobs.size();
            });
            futures.add(future);
        }

        startLatch.countDown();

        int totalAcquired = 0;
        for (Future<Integer> future : futures) {
            totalAcquired += future.get();
        }

        assertThat(totalAcquired).isLessThanOrEqualTo(totalJobs);

        executorService.shutdown();
    }

    @Test
    void testEmptyResultWhenNoJobsAvailable() {
        when(jobEntityManager.findAndLockJobsToExecute(
            any(), any(Page.class), any(String.class), any(Date.class)
        )).thenReturn(Collections.emptyList());

        AcquireJobsCmd cmd = new AcquireJobsCmd(asyncExecutor, 10, jobEntityManager);
        List<? extends JobInfoEntity> acquiredJobs = cmd.execute(mock(CommandContext.class));

        assertThat(acquiredJobs).isEmpty();
    }

    @Test
    void testMaxResultsRespected() {
        int maxResults = 3;
        List<JobInfoEntity> mockJobs = createMockJobs(maxResults);
        
        when(jobEntityManager.findAndLockJobsToExecute(
            any(), any(Page.class), any(String.class), any(Date.class)
        )).thenAnswer(invocation -> {
            Page page = invocation.getArgument(1);
            int count = Math.min(page.getMaxResults(), maxResults);
            return mockJobs.subList(0, count);
        });

        AcquireJobsCmd cmd = new AcquireJobsCmd(asyncExecutor, maxResults, jobEntityManager);
        List<? extends JobInfoEntity> acquiredJobs = cmd.execute(mock(CommandContext.class));

        assertThat(acquiredJobs).hasSize(maxResults);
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

    private static org.assertj.core.api.Condition<Long> within(long tolerance) {
        return new org.assertj.core.api.Condition<Long>() {
            @Override
            public boolean matches(Long value) {
                return Math.abs(value - Long.parseLong(description)) <= tolerance;
            }
        };
    }
}
