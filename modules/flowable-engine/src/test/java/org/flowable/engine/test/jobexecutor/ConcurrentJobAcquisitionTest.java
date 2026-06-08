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
import java.util.HashSet;
import java.util.List;
import java.util.Set;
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
import org.flowable.job.api.Job;
import org.flowable.job.service.JobService;
import org.flowable.job.service.JobServiceConfiguration;
import org.flowable.job.service.impl.asyncexecutor.AsyncExecutor;
import org.flowable.job.service.impl.cmd.AcquireJobsCmd;
import org.flowable.job.service.impl.persistence.entity.JobEntity;
import org.flowable.job.service.impl.persistence.entity.JobInfoEntity;
import org.junit.jupiter.api.Test;

/**
 * Test case for concurrent job acquisition to verify the atomic locking fix.
 * This test simulates multiple concurrent executors trying to acquire the same set of jobs
 * to verify that no job is acquired by multiple executors.
 *
 * @author Flowable
 */
public class ConcurrentJobAcquisitionTest extends JobExecutorTestCase {

    protected int numberOfJobs = 100;
    protected int numberOfThreads = 10;

    @Test
    void testConcurrentJobAcquisition() throws InterruptedException {
        CommandExecutor commandExecutor = processEngineConfiguration.getCommandExecutor();
        JobServiceConfiguration jobServiceConfiguration = processEngineConfiguration.getJobServiceConfiguration();
        JobService jobService = jobServiceConfiguration.getJobService();
        AsyncExecutor asyncExecutor = processEngineConfiguration.getAsyncExecutor();

        commandExecutor.execute(commandContext -> {
            Date now = new Date();
            for (int i = 0; i < numberOfJobs; i++) {
                JobEntity job = createTweetMessage("Concurrent job " + i);
                jobService.scheduleAsyncJob(job);
            }
            return null;
        });

        List<Job> allJobs = managementService.createJobQuery().list();
        assertThat(allJobs).hasSize(numberOfJobs);

        ExecutorService executorService = Executors.newFixedThreadPool(numberOfThreads);
        CountDownLatch startLatch = new CountDownLatch(1);
        CountDownLatch doneLatch = new CountDownLatch(numberOfThreads);
        List<List<? extends JobInfoEntity>> acquiredJobsPerThread = Collections.synchronizedList(new ArrayList<>());
        AtomicInteger totalAcquiredJobs = new AtomicInteger(0);

        for (int i = 0; i < numberOfThreads; i++) {
            executorService.submit(() -> {
                try {
                    startLatch.await();
                    List<? extends JobInfoEntity> acquiredJobs = commandExecutor.execute(
                        new AcquireJobsCmd(asyncExecutor, numberOfJobs, jobServiceConfiguration.getJobEntityManager())
                    );
                    acquiredJobsPerThread.add(acquiredJobs);
                    totalAcquiredJobs.addAndGet(acquiredJobs.size());
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                } finally {
                    doneLatch.countDown();
                }
            });
        }

        startLatch.countDown();
        assertThat(doneLatch.await(30, TimeUnit.SECONDS)).isTrue();
        executorService.shutdown();

        Set<String> acquiredJobIds = new HashSet<>();
        int duplicates = 0;
        for (List<? extends JobInfoEntity> acquiredJobs : acquiredJobsPerThread) {
            for (JobInfoEntity job : acquiredJobs) {
                if (!acquiredJobIds.add(job.getId())) {
                    duplicates++;
                }
            }
        }

        assertThat(duplicates).as("No duplicate job acquisition should occur").isZero();

        assertThat(totalAcquiredJobs.get()).isEqualTo(numberOfJobs);
        assertThat(acquiredJobIds).hasSize(numberOfJobs);

        commandExecutor.execute(commandContext -> {
            for (Job job : managementService.createJobQuery().list()) {
                JobEntity jobEntity = (JobEntity) job;
                assertThat(jobEntity.getLockOwner()).isNotNull();
                assertThat(jobEntity.getLockExpirationTime()).isNotNull();
                assertThat(jobEntity.getLockExpirationTime()).isAfter(new Date());
            }
            return null;
        });
    }

    @Test
    void testConcurrentAcquisitionWithMultipleCategories() throws InterruptedException {
        CommandExecutor commandExecutor = processEngineConfiguration.getCommandExecutor();
        JobServiceConfiguration jobServiceConfiguration = processEngineConfiguration.getJobServiceConfiguration();
        JobService jobService = jobServiceConfiguration.getJobService();

        commandExecutor.execute(commandContext -> {
            Date now = new Date();
            for (int i = 0; i < 50; i++) {
                JobEntity job = createTweetMessage("Category A job " + i);
                job.setCategory("category-a");
                jobService.scheduleAsyncJob(job);
            }
            for (int i = 0; i < 50; i++) {
                JobEntity job = createTweetMessage("Category B job " + i);
                job.setCategory("category-b");
                jobService.scheduleAsyncJob(job);
            }
            return null;
        });

        AsyncExecutor asyncExecutor = processEngineConfiguration.getAsyncExecutor();
        asyncExecutor.getJobServiceConfiguration().setEnabledJobCategories(java.util.Arrays.asList("category-a"));

        ExecutorService executorService = Executors.newFixedThreadPool(8);
        CountDownLatch startLatch = new CountDownLatch(1);
        CountDownLatch doneLatch = new CountDownLatch(8);
        List<List<? extends JobInfoEntity>> acquiredJobsPerThread = Collections.synchronizedList(new ArrayList<>());

        for (int i = 0; i < 8; i++) {
            executorService.submit(() -> {
                try {
                    startLatch.await();
                    List<? extends JobInfoEntity> acquiredJobs = commandExecutor.execute(
                        new AcquireJobsCmd(asyncExecutor, 100, jobServiceConfiguration.getJobEntityManager())
                    );
                    acquiredJobsPerThread.add(acquiredJobs);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                } finally {
                    doneLatch.countDown();
                }
            });
        }

        startLatch.countDown();
        assertThat(doneLatch.await(30, TimeUnit.SECONDS)).isTrue();
        executorService.shutdown();

        Set<String> acquiredJobIds = new HashSet<>();
        int duplicates = 0;
        int totalAcquired = 0;
        for (List<? extends JobInfoEntity> acquiredJobs : acquiredJobsPerThread) {
            for (JobInfoEntity job : acquiredJobs) {
                totalAcquired++;
                if (!acquiredJobIds.add(job.getId())) {
                    duplicates++;
                }
            }
        }

        assertThat(duplicates).as("No duplicate job acquisition should occur").isZero();
        assertThat(totalAcquired).isEqualTo(50);
        assertThat(acquiredJobIds).hasSize(50);

        long categoryBJobs = managementService.createJobQuery().list().stream()
            .filter(j -> "category-b".equals(((JobEntity) j).getCategory()))
            .filter(j -> ((JobEntity) j).getLockOwner() != null)
            .count();
        assertThat(categoryBJobs).isZero();
    }
}
