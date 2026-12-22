/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.pulsar.broker.resourcegroup;

import static org.mockito.Mockito.mock;
import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Policy.Expiration;
import com.google.common.collect.Lists;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.config.Configurator;
import org.apache.pulsar.broker.auth.MockedPulsarServiceBaseTest;
import org.apache.pulsar.broker.resourcegroup.ResourceGroup.BytesAndMessagesCount;
import org.apache.pulsar.broker.resourcegroup.ResourceGroup.PerBrokerUsageStats;
import org.apache.pulsar.broker.resourcegroup.ResourceGroup.PerMonitoringClassFields;
import org.apache.pulsar.broker.resourcegroup.ResourceGroup.ResourceGroupMonitoringClass;
import org.apache.pulsar.broker.service.persistent.DispatchRateLimiter;
import org.apache.pulsar.broker.service.resource.usage.ResourceUsage;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.common.naming.NamespaceName;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.policies.data.ClusterData;
import org.apache.pulsar.common.policies.data.DispatchRate;
import org.apache.pulsar.utils.TestLogAppender;
import org.awaitility.Awaitility;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.testng.Assert;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

@Test(groups = "flaky")
public class ResourceGroupServiceTest extends MockedPulsarServiceBaseTest {
    @BeforeClass
    @Override
    protected void setup() throws Exception {
        super.internalSetup();
        this.prepareData();

        ResourceQuotaCalculator dummyQuotaCalc = new ResourceQuotaCalculator() {
            @Override
            public boolean needToReportLocalUsage(long currentBytesUsed, long lastReportedBytes,
                                                  long currentMessagesUsed, long lastReportedMessages,
                                                  long lastReportTimeMSecsSinceEpoch) {
                final int maxSuppressRounds = conf.getResourceUsageMaxUsageReportSuppressRounds();
                if (++numLocalReportsEvaluated % maxSuppressRounds == (maxSuppressRounds - 1)) {
                    return true;
                }

                return false;
            }

            @Override
            public long computeLocalQuota(long confUsage, long myUsage, long[] allUsages) {
                // Note: as a side effect of simply incrementing/returning numAnonymousQuotaCalculations, we will also
                // set up the quota of bytes/messages accordingly in various rounds of calling into dummyQuotaCalc();
                // so, successive rounds will get (for quota <bytes, messages>): <1, 2>, <3, 4>, ...
                return ++numAnonymousQuotaCalculations;
            }

            private long numLocalReportsEvaluated;
        };

        // Somehow, pulsar.resourceUsageTransportManager is null here; work around for now.
        ResourceUsageTopicTransportManager transportMgr = new ResourceUsageTopicTransportManager(pulsar);
        this.rgs = new ResourceGroupService(pulsar, TimeUnit.MILLISECONDS, transportMgr, dummyQuotaCalc);
    }

    @AfterClass(alwaysRun = true)
    @Override
    protected void cleanup() throws Exception {
        log.info("numAnonymousQuotaCalculations={}", this.numAnonymousQuotaCalculations);

        super.internalCleanup();
    }

    // Measure the overhead for a lookup in the codepath, going through ResourceGroupService.
    @Test
    public void measureOpsTime() throws PulsarAdminException {
        long mSecsStart, mSecsEnd, diffMsecs;
        final int numPerfTestIterations = 1_000;
        org.apache.pulsar.common.policies.data.ResourceGroup rgConfig =
                new org.apache.pulsar.common.policies.data.ResourceGroup();
        BytesAndMessagesCount stats = new BytesAndMessagesCount();
        ResourceGroupMonitoringClass monClass;
        final String rgName = "measureRGIncStatTime";

        rgs.resourceGroupCreate(rgName, rgConfig);
        ResourceGroup rg = rgs.resourceGroupGet("measureRGIncStatTime");

        // Direct op on the resource group
        mSecsStart = System.currentTimeMillis();
        for (int ix = 0; ix < numPerfTestIterations; ix++) {
            for (int monClassIdx = 0; monClassIdx < ResourceGroupMonitoringClass.values().length; monClassIdx++) {
                monClass = ResourceGroupMonitoringClass.values()[monClassIdx];
                rg.incrementLocalUsageStats(monClass, stats,
                        monClass.equals(ResourceGroupMonitoringClass.ReplicationDispatch) ? "r2" : null);
            }
        }
        mSecsEnd = System.currentTimeMillis();
        diffMsecs = mSecsEnd - mSecsStart;
        log.info("{} iterations of incrementLocalUsageStats on retRG in {} msecs ({} usecs for each)",
                numPerfTestIterations, diffMsecs, (1000 * (float) diffMsecs) / numPerfTestIterations);

        // Going through the resource-group service
        final TopicName topicName = TopicName.get("SomeTenant/SomeNameSpace/my-topic");
        rgs.registerTopic(rgName, topicName);
        final String tenantName = topicName.getTenant();
        final String namespaceName = topicName.getNamespace();
        rgs.registerTenant(rgName, tenantName);
        final NamespaceName tenantAndNamespaceName = topicName.getNamespaceObject();
        rgs.registerNameSpace(rgName, tenantAndNamespaceName);
        mSecsStart = System.currentTimeMillis();
        for (int ix = 0; ix < numPerfTestIterations; ix++) {
            for (int monClassIdx = 0; monClassIdx < ResourceGroupMonitoringClass.values().length; monClassIdx++) {
                monClass = ResourceGroupMonitoringClass.values()[monClassIdx];
                rgs.incrementUsage(tenantName, namespaceName, topicName.toString(), monClass, stats,
                        monClass.equals(ResourceGroupMonitoringClass.ReplicationDispatch) ? "r2" : null);
            }
        }
        mSecsEnd = System.currentTimeMillis();
        diffMsecs = mSecsEnd - mSecsStart;
        log.info("{} iterations of incrementUsage on RGS in {} msecs ({} usecs for each)",
                numPerfTestIterations, diffMsecs, (1000 * (float) diffMsecs) / numPerfTestIterations);
        rgs.unRegisterTenant(rgName, tenantName);
        rgs.unRegisterNameSpace(rgName, tenantAndNamespaceName);
        rgs.unRegisterTopic(topicName);

        // The overhead of a RG lookup
        mSecsStart = System.currentTimeMillis();
        for (int ix = 0; ix < numPerfTestIterations; ix++) {
            rgs.resourceGroupGet(rg.resourceGroupName);
        }
        mSecsEnd = System.currentTimeMillis();
        diffMsecs = mSecsEnd - mSecsStart;
        log.info("{} iterations of GET on RGS in {} msecs ({} usecs for each)",
                numPerfTestIterations, diffMsecs, (1000 * (float) diffMsecs) / numPerfTestIterations);

        rgs.resourceGroupDelete(rgName);
    }

    @Test
    public void testReplicatorResourceGroupOps() throws PulsarAdminException {
        String rgName = "testRG-" + System.currentTimeMillis();
        org.apache.pulsar.common.policies.data.ResourceGroup rgConfig =
                new org.apache.pulsar.common.policies.data.ResourceGroup();
        rgConfig.setReplicationDispatchRateInBytes(2000L);
        rgConfig.setReplicationDispatchRateInMsgs(400L);

        rgs.resourceGroupCreate(rgName, rgConfig);
        ResourceGroup retRG = rgs.resourceGroupGet(rgName);
        Assert.assertNotEquals(retRG, null);

        PerMonitoringClassFields r1 = retRG.getMonitoredEntity(ResourceGroupMonitoringClass.ReplicationDispatch, "r1");
        Assert.assertEquals(r1.configValuesPerPeriod.bytes,
                rgConfig.getReplicationDispatchRateInBytes().longValue());
        Assert.assertEquals(r1.configValuesPerPeriod.messages,
                rgConfig.getReplicationDispatchRateInMsgs().intValue());

        AtomicReference<ResourceGroupDispatchLimiter> r1Limiter = new AtomicReference<>();
        retRG.registerReplicatorDispatchRateLimiter("r1", r1Limiter::set);
        AtomicReference<ResourceGroupDispatchLimiter> r2Limiter = new AtomicReference<>();
        retRG.registerReplicatorDispatchRateLimiter("r2", r2Limiter::set);

        Assert.assertEquals(r1Limiter.get(), r2Limiter.get());
        Assert.assertEquals(r1Limiter.get().getDispatchRateOnByte(),
                rgConfig.getReplicationDispatchRateInBytes().longValue());
        Assert.assertEquals(r1Limiter.get().getDispatchRateOnMsg(),
                rgConfig.getReplicationDispatchRateInMsgs().longValue());

        // Update the default rate limitation.
        rgConfig.setReplicationDispatchRateInBytes(rgConfig.getReplicationDispatchRateInBytes() * 10);
        rgConfig.setReplicationDispatchRateInMsgs(rgConfig.getReplicationDispatchRateInMsgs() * 10);
        rgs.resourceGroupUpdate(rgName, rgConfig);

        Assert.assertEquals(r1Limiter.get(), r2Limiter.get());
        Assert.assertEquals(r1Limiter.get().getDispatchRateOnByte(),
                rgConfig.getReplicationDispatchRateInBytes().longValue());
        Assert.assertEquals(r1Limiter.get().getDispatchRateOnMsg(),
                rgConfig.getReplicationDispatchRateInMsgs().longValue());

        r1 = retRG.getMonitoredEntity(ResourceGroupMonitoringClass.ReplicationDispatch, "r1");
        Assert.assertEquals(r1.configValuesPerPeriod.bytes,
                rgConfig.getReplicationDispatchRateInBytes().longValue());
        Assert.assertEquals(r1.configValuesPerPeriod.messages,
                rgConfig.getReplicationDispatchRateInMsgs().intValue());

        // Set up the specific rate limitation based on the remote cluster.
        Map<String, DispatchRate> replicatorLimiterMap = new ConcurrentHashMap<>();
        // r1
        DispatchRate newR1Limiter =
                DispatchRate.builder().dispatchThrottlingRateInMsg(1024).dispatchThrottlingRateInByte(200).build();
        replicatorLimiterMap.put(retRG.getReplicatorDispatchRateLimiterKey("r1"), newR1Limiter);
        rgConfig.setReplicatorDispatchRate(replicatorLimiterMap);
        rgs.resourceGroupUpdate(rgName, rgConfig);

        Assert.assertNotEquals(r1Limiter.get(), r2Limiter.get());
        Assert.assertEquals(r1Limiter.get().getDispatchRateOnByte(), newR1Limiter.getDispatchThrottlingRateInByte());
        Assert.assertEquals(r1Limiter.get().getDispatchRateOnMsg(), newR1Limiter.getDispatchThrottlingRateInMsg());
        Assert.assertEquals(r2Limiter.get().getDispatchRateOnByte(),
                rgConfig.getReplicationDispatchRateInBytes().longValue());
        Assert.assertEquals(r2Limiter.get().getDispatchRateOnMsg(),
                rgConfig.getReplicationDispatchRateInMsgs().longValue());
        r1 = retRG.getMonitoredEntity(ResourceGroupMonitoringClass.ReplicationDispatch, "r1");
        Assert.assertEquals(r1.configValuesPerPeriod.bytes, newR1Limiter.getDispatchThrottlingRateInByte());
        Assert.assertEquals(r1.configValuesPerPeriod.messages, newR1Limiter.getDispatchThrottlingRateInMsg());

        // r2
        DispatchRate newR2Limiter =
                DispatchRate.builder().dispatchThrottlingRateInMsg(2048).dispatchThrottlingRateInByte(400).build();
        replicatorLimiterMap.put(retRG.getReplicatorDispatchRateLimiterKey("r2"), newR2Limiter);
        rgs.resourceGroupUpdate(rgName, rgConfig);

        Assert.assertNotEquals(r1Limiter.get(), r2Limiter.get());
        Assert.assertEquals(r1Limiter.get().getDispatchRateOnByte(), newR1Limiter.getDispatchThrottlingRateInByte());
        Assert.assertEquals(r1Limiter.get().getDispatchRateOnMsg(), newR1Limiter.getDispatchThrottlingRateInMsg());
        Assert.assertEquals(r2Limiter.get().getDispatchRateOnByte(), newR2Limiter.getDispatchThrottlingRateInByte());
        Assert.assertEquals(r2Limiter.get().getDispatchRateOnMsg(), newR2Limiter.getDispatchThrottlingRateInMsg());

        PerMonitoringClassFields r2 = retRG.getMonitoredEntity(ResourceGroupMonitoringClass.ReplicationDispatch, "r2");
        Assert.assertEquals(r2.configValuesPerPeriod.bytes, newR2Limiter.getDispatchThrottlingRateInByte());
        Assert.assertEquals(r2.configValuesPerPeriod.messages, newR2Limiter.getDispatchThrottlingRateInMsg());

        // remove r1
        replicatorLimiterMap.remove(retRG.getReplicatorDispatchRateLimiterKey("r1"));
        rgs.resourceGroupUpdate(rgName, rgConfig);
        Assert.assertEquals(r1Limiter.get().getDispatchRateOnByte(),
                rgConfig.getReplicationDispatchRateInBytes().longValue());
        Assert.assertEquals(r1Limiter.get().getDispatchRateOnMsg(),
                rgConfig.getReplicationDispatchRateInMsgs().longValue());
        Assert.assertEquals(r2Limiter.get().getDispatchRateOnByte(), newR2Limiter.getDispatchThrottlingRateInByte());
        Assert.assertEquals(r2Limiter.get().getDispatchRateOnMsg(), newR2Limiter.getDispatchThrottlingRateInMsg());

        r1 = retRG.getMonitoredEntity(ResourceGroupMonitoringClass.ReplicationDispatch, "r1");
        Assert.assertEquals(r1.configValuesPerPeriod.bytes,
                rgConfig.getReplicationDispatchRateInBytes().longValue());
        Assert.assertEquals(r1.configValuesPerPeriod.messages,
                rgConfig.getReplicationDispatchRateInMsgs().intValue());

        // remove r2
        replicatorLimiterMap.remove(retRG.getReplicatorDispatchRateLimiterKey("r2"));
        rgs.resourceGroupUpdate(rgName, rgConfig);
        Assert.assertEquals(r1Limiter.get().getDispatchRateOnByte(),
                rgConfig.getReplicationDispatchRateInBytes().longValue());
        Assert.assertEquals(r1Limiter.get().getDispatchRateOnMsg(),
                rgConfig.getReplicationDispatchRateInMsgs().longValue());
        Assert.assertEquals(r2Limiter.get().getDispatchRateOnByte(),
                rgConfig.getReplicationDispatchRateInBytes().longValue());
        Assert.assertEquals(r2Limiter.get().getDispatchRateOnMsg(),
                rgConfig.getReplicationDispatchRateInMsgs().longValue());

        r2 = retRG.getMonitoredEntity(ResourceGroupMonitoringClass.ReplicationDispatch, "r2");
        Assert.assertEquals(r2.configValuesPerPeriod.bytes,
                rgConfig.getReplicationDispatchRateInBytes().longValue());
        Assert.assertEquals(r2.configValuesPerPeriod.messages,
                rgConfig.getReplicationDispatchRateInMsgs().intValue());

        rgs.resourceGroupDelete(rgName);

        // Check the rate limiters are removed.
        Assert.assertNull(r1Limiter.get());
        Assert.assertNull(r2Limiter.get());
    }

    @Test
    public void testResourceGroupOps() throws PulsarAdminException, InterruptedException {
        org.apache.pulsar.common.policies.data.ResourceGroup rgConfig =
                new org.apache.pulsar.common.policies.data.ResourceGroup();
        final String rgName = "testRG";
        final String randomRgName = "Something";
        rgConfig.setPublishRateInBytes(15000L);
        rgConfig.setPublishRateInMsgs(100);
        rgConfig.setDispatchRateInBytes(40000L);
        rgConfig.setDispatchRateInMsgs(500);
        rgConfig.setReplicationDispatchRateInBytes(2000L);
        rgConfig.setReplicationDispatchRateInMsgs(400L);

        int initialNumQuotaCalculations = numAnonymousQuotaCalculations;
        rgs.resourceGroupCreate(rgName, rgConfig);

        Assert.assertThrows(PulsarAdminException.class, () -> rgs.resourceGroupCreate(rgName, rgConfig));

        org.apache.pulsar.common.policies.data.ResourceGroup randomConfig =
                new org.apache.pulsar.common.policies.data.ResourceGroup();
        Assert.assertThrows(PulsarAdminException.class, () -> rgs.resourceGroupUpdate(randomRgName, randomConfig));

        rgConfig.setPublishRateInBytes(rgConfig.getPublishRateInBytes() * 10);
        rgConfig.setPublishRateInMsgs(rgConfig.getPublishRateInMsgs() * 10);
        rgConfig.setDispatchRateInBytes(rgConfig.getDispatchRateInBytes() / 10);
        rgConfig.setDispatchRateInMsgs(rgConfig.getDispatchRateInMsgs() / 10);
        rgConfig.setReplicationDispatchRateInBytes(rgConfig.getReplicationDispatchRateInBytes() / 10);
        rgConfig.setReplicationDispatchRateInMsgs(rgConfig.getReplicationDispatchRateInMsgs() / 10);
        rgs.resourceGroupUpdate(rgName, rgConfig);

        Assert.assertEquals(rgs.getNumResourceGroups(), 1);

        Assert.assertNull(rgs.resourceGroupGet(randomRgName));

        ResourceGroup retRG = rgs.resourceGroupGet(rgName);
        Assert.assertNotEquals(retRG, null);

        PerMonitoringClassFields monClassFields;
        monClassFields = retRG.getMonitoredEntity(ResourceGroupMonitoringClass.Publish, null);
        Assert.assertEquals(monClassFields.configValuesPerPeriod.bytes, rgConfig.getPublishRateInBytes().longValue());
        Assert.assertEquals(monClassFields.configValuesPerPeriod.messages, rgConfig.getPublishRateInMsgs().intValue());
        monClassFields = retRG.getMonitoredEntity(ResourceGroupMonitoringClass.Dispatch, null);
        Assert.assertEquals(monClassFields.configValuesPerPeriod.bytes, rgConfig.getDispatchRateInBytes().longValue());
        Assert.assertEquals(monClassFields.configValuesPerPeriod.messages, rgConfig.getDispatchRateInMsgs().intValue());
        monClassFields = retRG.getMonitoredEntity(ResourceGroupMonitoringClass.ReplicationDispatch, "r1");
        Assert.assertEquals(monClassFields.configValuesPerPeriod.bytes,
                rgConfig.getReplicationDispatchRateInBytes().longValue());
        Assert.assertEquals(monClassFields.configValuesPerPeriod.messages,
                rgConfig.getReplicationDispatchRateInMsgs().intValue());

        Assert.assertThrows(PulsarAdminException.class, () -> rgs.resourceGroupDelete(randomRgName));

        Assert.assertEquals(rgs.getNumResourceGroups(), 1);

        final String someRandomTopic = "persistent://FakeTenant/FakeNameSpace/FakeTopic";
        final TopicName topic = TopicName.get(someRandomTopic);
        final String tenantName = topic.getTenant();
        final String namespaceName = topic.getNamespacePortion();
        rgs.registerTenant(rgName, tenantName);

        final NamespaceName tenantAndNamespace = NamespaceName.get(tenantName, namespaceName);
        rgs.registerNameSpace(rgName, tenantAndNamespace);
        rgs.registerTopic(rgName, topic);

        // Delete of our valid config should throw until we unref correspondingly.
        Assert.assertThrows(PulsarAdminException.class, () -> rgs.resourceGroupDelete(rgName));

        // Attempt to report for a few rounds (simulating a fill usage with transport mgr).
        // It should say "we need to report now" every 'maxUsageReportSuppressRounds' rounds,
        // even if usage does not change.
        retRG.getMonitoringClassFieldsMap().forEach((k, v) -> {
            List<ResourceUsage> usageList = new ArrayList<>();
            for (int idx = 0; idx < conf.getResourceUsageMaxUsageReportSuppressRounds(); idx++) {
                ResourceUsage usage = new ResourceUsage();
                usageList.add(usage);
                retRG.setUsageInMonitoredEntity(usage);
            }
            // Expect to see at least one true and at least one false.
            Assert.assertTrue(usageList.stream()
                    .anyMatch(n -> n.hasPublish() || n.hasDispatch() || n.getReplicatorsCount() != 0));
            Assert.assertTrue(usageList.stream()
                    .anyMatch(n -> (!n.hasPublish()) && (!n.hasDispatch()) && (n.getReplicatorsCount() == 0)));
        });

        rgs.unRegisterTopic(topic);

        BytesAndMessagesCount publishQuota = rgs.getPublishRateLimiters(rgName);

        // Calculated quota is synthetically set to the number of quota-calculation callbacks.
        int numQuotaCalcsDuringTest = numAnonymousQuotaCalculations - initialNumQuotaCalculations;
        if (numQuotaCalcsDuringTest == 0) {
            // Quota calculations were not done yet during this test; we expect to see the default "initial" setting.
            Assert.assertEquals(publishQuota.messages, rgConfig.getPublishRateInMsgs().intValue());
            Assert.assertEquals(publishQuota.bytes, rgConfig.getPublishRateInBytes().longValue());
        }

        // Calculate the quota synchronously while an attachment still exists
        rgs.calculateQuotaForAllResourceGroups();
        publishQuota = rgs.getPublishRateLimiters(rgName);
        // The bytes/messages are (synthetically) set from numAnonymousQuotaCalculations in the above round of
        // calls, or some later round (since the periodic call to calculateQuotaForAllResourceGroups() would be
        // ongoing). So, we expect bytes/messages setting to be more than 0 and at most numAnonymousQuotaCalculations.
        Assert.assertTrue(publishQuota.messages > 0 && publishQuota.messages <= numAnonymousQuotaCalculations);
        Assert.assertTrue(publishQuota.bytes > 0 && publishQuota.bytes <= numAnonymousQuotaCalculations);

        // Now it is safe to detach. After this point the service is intentionally idle.
        rgs.unRegisterTenant(rgName, tenantName);
        rgs.unRegisterNameSpace(rgName, tenantAndNamespace);

        rgs.resourceGroupDelete(rgName);
        Assert.assertThrows(PulsarAdminException.class, () -> rgs.getPublishRateLimiters(rgName));

        Assert.assertEquals(rgs.getNumResourceGroups(), 0);

        Assert.assertEquals(rgs.getTopicConsumeStats().estimatedSize(), 0);
        Assert.assertEquals(rgs.getTopicProduceStats().estimatedSize(), 0);
        Assert.assertEquals(rgs.getReplicationDispatchStats().estimatedSize(), 0);
        Assert.assertEquals(rgs.getTopicToReplicatorsMap().size(), 0);
    }

    @Test
    public void testCleanupStatsWhenUnRegisterTopic()
            throws PulsarAdminException {
        String tenantName = UUID.randomUUID().toString();
        org.apache.pulsar.common.policies.data.ResourceGroup rgConfig =
                new org.apache.pulsar.common.policies.data.ResourceGroup();
        final String rgName = UUID.randomUUID().toString();
        rgConfig.setPublishRateInBytes(15000L);
        rgConfig.setPublishRateInMsgs(100);
        rgConfig.setDispatchRateInBytes(40000L);
        rgConfig.setDispatchRateInMsgs(500);
        rgConfig.setReplicationDispatchRateInBytes(2000L);
        rgConfig.setReplicationDispatchRateInMsgs(400L);

        rgs.resourceGroupCreate(rgName, rgConfig);
        String nsName = tenantName + "/" + UUID.randomUUID();
        TopicName topicName = TopicName.get(nsName + "/" + UUID.randomUUID());
        String topic = topicName.toString();

        rgs.registerTopic(rgName, topicName);

        // Simulate replicator
        rgs.updateStatsWithDiff(topic, "remote-cluster", tenantName, nsName, 1, 1,
                ResourceGroupMonitoringClass.ReplicationDispatch);
        rgs.updateStatsWithDiff(topic, null, tenantName, nsName, 1, 1,
                ResourceGroupMonitoringClass.Publish);
        rgs.updateStatsWithDiff(topic, null, tenantName, nsName, 1, 1,
                ResourceGroupMonitoringClass.Dispatch);
        Assert.assertEquals(rgs.getTopicProduceStats().asMap().size(), 1);
        Assert.assertEquals(rgs.getTopicConsumeStats().asMap().size(), 1);
        Assert.assertEquals(rgs.getReplicationDispatchStats().asMap().size(), 1);
        Assert.assertEquals(rgs.getTopicToReplicatorsMap().size(), 1);
        Set<String> replicators =
                rgs.getTopicToReplicatorsMap().get(rgs.getTopicToReplicatorsMap().keys().nextElement());
        Assert.assertEquals(replicators.size(), 1);

        rgs.unRegisterTopic(TopicName.get(topic));

        Assert.assertEquals(rgs.getTopicProduceStats().asMap().size(), 0);
        Assert.assertEquals(rgs.getTopicConsumeStats().asMap().size(), 0);
        Assert.assertEquals(rgs.getReplicationDispatchStats().asMap().size(), 0);
        Assert.assertEquals(rgs.getReplicationDispatchStats().asMap().size(), 0);
        Assert.assertEquals(rgs.getTopicToReplicatorsMap().size(), 0);

        rgs.resourceGroupDelete(rgName);
    }

    @Test
    public void testCleanupStatsWhenUnRegisterNamespace()
            throws PulsarAdminException {
        String tenantName = UUID.randomUUID().toString();
        org.apache.pulsar.common.policies.data.ResourceGroup rgConfig =
                new org.apache.pulsar.common.policies.data.ResourceGroup();
        final String rgName = UUID.randomUUID().toString();
        rgConfig.setPublishRateInBytes(15000L);
        rgConfig.setPublishRateInMsgs(100);
        rgConfig.setDispatchRateInBytes(40000L);
        rgConfig.setDispatchRateInMsgs(500);
        rgConfig.setReplicationDispatchRateInBytes(2000L);
        rgConfig.setReplicationDispatchRateInMsgs(400L);

        rgs.resourceGroupCreate(rgName, rgConfig);
        String nsName = tenantName + "/" + UUID.randomUUID();
        TopicName topicName = TopicName.get(nsName + "/" + UUID.randomUUID());
        String topic = topicName.toString();

        rgs.registerNameSpace(rgName, topicName.getNamespaceObject());

        // Simulate replicator
        rgs.updateStatsWithDiff(topic, "remote-cluster", tenantName, nsName, 1, 1,
                ResourceGroupMonitoringClass.ReplicationDispatch);
        rgs.updateStatsWithDiff(topic, null, tenantName, nsName, 1, 1,
                ResourceGroupMonitoringClass.Publish);
        rgs.updateStatsWithDiff(topic, null, tenantName, nsName, 1, 1,
                ResourceGroupMonitoringClass.Dispatch);
        Assert.assertEquals(rgs.getTopicProduceStats().asMap().size(), 1);
        Assert.assertEquals(rgs.getTopicConsumeStats().asMap().size(), 1);
        Assert.assertEquals(rgs.getReplicationDispatchStats().asMap().size(), 1);
        Set<String> replicators =
                rgs.getTopicToReplicatorsMap().get(rgs.getTopicToReplicatorsMap().keys().nextElement());
        Assert.assertEquals(replicators.size(), 1);

        rgs.unRegisterNameSpace(rgName, topicName.getNamespaceObject());

        Assert.assertEquals(rgs.getTopicProduceStats().asMap().size(), 0);
        Assert.assertEquals(rgs.getTopicConsumeStats().asMap().size(), 0);
        Assert.assertEquals(rgs.getReplicationDispatchStats().asMap().size(), 0);
        Assert.assertEquals(rgs.getTopicToReplicatorsMap().size(), 0);

        rgs.resourceGroupDelete(rgName);
    }

    @Test
    public void testRemoteUsageLogKeepsPreviousReport() throws Exception {
        String name = "rg-usage-log";
        ResourceGroup group = new ResourceGroup(rgs, name, new org.apache.pulsar.common.policies.data.ResourceGroup());
        var logger = LogManager.getLogger(ResourceGroupService.class);
        Level previous = logger.getLevel();
        Configurator.setLevel(logger.getName(), Level.DEBUG);
        try (TestLogAppender appender = TestLogAppender.create(ResourceGroupService.class)) {
            ResourceUsage report = new ResourceUsage();
            report.setPublish().setBytesPerPeriod(100).setMessagesPerPeriod(2);
            group.rgResourceUsageListener("broker-1", report);
            report.getPublish().setBytesPerPeriod(350).setMessagesPerPeriod(7);
            group.rgResourceUsageListener("broker-1", report);

            var updates = appender.getEvents().stream()
                    .map(event -> event.getMessage().getFormattedMessage())
                    .filter(message -> message.startsWith("resourceUsageListener for RG=" + name + ":"))
                    .toList();
            Assert.assertEquals(updates.size(), 2);
            Assert.assertTrue(updates.get(0).endsWith("bytes=100 (old =-1), messages=2 (old=-1)"), updates.get(0));
            Assert.assertTrue(updates.get(1).endsWith("bytes=350 (old =100), messages=7 (old=2)"), updates.get(1));
        } finally {
            Configurator.setLevel(logger.getName(), previous);
        }
    }

    /**
     * Validates that ResourceGroupService#close() cancels scheduled tasks, clears futures and state.
     * Steps:
     * 1) Start periodic tasks by creating a resource group and attaching a namespace.
     * 2) Assert both futures are non-null (tasks are scheduled) and the schedulersRunning flag is true.
     * 3) Let try-with-resources close the service, then assert both futures are null, schedulersRunning is false,
     * and the resource group map is cleared.
     */
    @Test(timeOut = 60000)
    public void testClose() throws Exception {
        final String rg = "rg-close";
        final NamespaceName ns = NamespaceName.get("t-close/ns-close");

        // Create the service once so we can assert state after the try-with-resources closes it.
        ResourceGroupService service = createResourceGroupService();
        try (ResourceGroupService ignored = service) {
            // Start the periodic tasks: create RG and attach a namespace.
            service.resourceGroupCreate(rg, new org.apache.pulsar.common.policies.data.ResourceGroup());
            service.registerNameSpace(rg, ns);

            // Ensure tasks are started
            Assert.assertNotNull(service.getAggregateLocalUsagePeriodicTask(),
                    "Aggregate task should be scheduled.");
            Assert.assertNotNull(service.getCalculateQuotaPeriodicTask(),
                    "Quota task should be scheduled.");
            Assert.assertTrue(service.isSchedulersRunning(),
                    "SchedulersRunning flag should be true when tasks are active.");

            // Do not call service.close() here. The try-with-resources will close it and ensure cleanup.
        }

        // After the try-with-resources block, service.close() has been invoked automatically.
        // Postconditions: futures cleared to null, internal state cleared, flag off.
        Assert.assertNull(service.getAggregateLocalUsagePeriodicTask(),
                "Aggregate task future must be null after close().");
        Assert.assertNull(service.getCalculateQuotaPeriodicTask(),
                "Quota task future must be null after close().");
        Assert.assertEquals(service.getNumResourceGroups(), 0,
                "Resource group map should be cleared by close().");
        Assert.assertFalse(service.isSchedulersRunning(),
                "SchedulersRunning flag should be false after close().");
    }

    private void assertTopicStatsCache(Cache<String, BytesAndMessagesCount> cache, long durationMS) {
        Optional<Expiration<String, BytesAndMessagesCount>> expirationOptional =
                cache.policy().expireAfterAccess();
        Assert.assertTrue(expirationOptional.isPresent());
        Expiration<String, BytesAndMessagesCount> expiration = expirationOptional.get();
        Assert.assertEquals(expiration.getExpiresAfter().toMillis(), durationMS);
    }

    @Test
    public void testTopicStatsCache() {
        long ms = 2_000;
        Cache<String, BytesAndMessagesCount> cache =
                pulsar.getResourceGroupServiceManager().newStatsCache(TimeUnit.MILLISECONDS.toMillis(ms));
        String key = "topic-1";
        BytesAndMessagesCount value = new BytesAndMessagesCount();
        cache.put(key, value);
        Assert.assertEquals(cache.getIfPresent(key), value);
        Awaitility.await().pollDelay(ms + 200, TimeUnit.MILLISECONDS).untilAsserted(() -> {
            Assert.assertNull(cache.getIfPresent(key));
        });

        long expMS =
                TimeUnit.SECONDS.toMillis(pulsar.getConfiguration().getResourceUsageTransportPublishIntervalInSecs())
                        * 2;
        assertTopicStatsCache(pulsar.getResourceGroupServiceManager().getTopicConsumeStats(), expMS);
        assertTopicStatsCache(pulsar.getResourceGroupServiceManager().getTopicProduceStats(), expMS);
        assertTopicStatsCache(pulsar.getResourceGroupServiceManager().getReplicationDispatchStats(), expMS);
    }

    @Test
    public void testBrokerStatsCache() throws PulsarAdminException {
        long ms = 2_000;
        String key = "broker-1";
        PerBrokerUsageStats value = new PerBrokerUsageStats();
        PerMonitoringClassFields perMonitoringClassFields = PerMonitoringClassFields.create(ms);
        Cache<String, PerBrokerUsageStats> usageFromOtherBrokers = perMonitoringClassFields.usageFromOtherBrokers;
        usageFromOtherBrokers.put(key, value);
        Assert.assertEquals(usageFromOtherBrokers.getIfPresent(key), value);
        Awaitility.await().atMost(ms + 500, TimeUnit.MILLISECONDS).untilAsserted(() -> {
            Assert.assertNull(usageFromOtherBrokers.getIfPresent(key));
        });

        org.apache.pulsar.common.policies.data.ResourceGroup rgConfig =
                new org.apache.pulsar.common.policies.data.ResourceGroup();
        final String rgName = UUID.randomUUID().toString();
        rgConfig.setPublishRateInBytes(15000L);
        rgConfig.setPublishRateInMsgs(100);
        rgConfig.setDispatchRateInBytes(40000L);
        rgConfig.setDispatchRateInMsgs(500);
        rgConfig.setReplicationDispatchRateInBytes(2000L);
        rgConfig.setReplicationDispatchRateInMsgs(400L);

        ResourceGroupService resourceGroupServiceManager = pulsar.getResourceGroupServiceManager();
        resourceGroupServiceManager.resourceGroupCreate(rgName, rgConfig);
        ResourceGroup resourceGroup = resourceGroupServiceManager.resourceGroupGet(rgName);
        PerMonitoringClassFields publishMonitoredEntity =
                resourceGroup.getMonitoredEntity(ResourceGroupMonitoringClass.Publish, null);
        Cache<String, PerBrokerUsageStats> cache = publishMonitoredEntity.usageFromOtherBrokers;
        Optional<Expiration<String, PerBrokerUsageStats>> expirationOptional =
                cache.policy().expireAfterWrite();
        Assert.assertTrue(expirationOptional.isPresent());
        Expiration<String, PerBrokerUsageStats> brokerUsageStatsExpiration = expirationOptional.get();

        long statsDuration =
                TimeUnit.SECONDS.toMillis(pulsar.getConfiguration().getResourceUsageTransportPublishIntervalInSecs())
                        * conf.getResourceUsageMaxUsageReportSuppressRounds() * 2;
        Assert.assertEquals(brokerUsageStatsExpiration.getExpiresAfter().toMillis(), statsDuration);
    }

    protected String getReplicatorDispatchRateLimiterKey(String remoteCluster) {
        return DispatchRateLimiter.getReplicatorDispatchRateKey(pulsar.getConfiguration().getClusterName(),
                remoteCluster);
    }

    @Test
    public void testPublishAndDispatchQuotaCalculation() throws PulsarAdminException {
        // Mocks and setup
        ResourceUsageTransportManager resourceUsageTransportManager = mock(ResourceUsageTransportManager.class);
        ResourceGroupService resourceGroupService = new ResourceGroupService(
                pulsar, TimeUnit.HOURS, resourceUsageTransportManager,
                new ResourceQuotaCalculatorImpl(pulsar)
        );

        // Setup: Resource Group Configuration
        String rg1Name = UUID.randomUUID().toString();
        org.apache.pulsar.common.policies.data.ResourceGroup rg1Config =
                new org.apache.pulsar.common.policies.data.ResourceGroup();
        rg1Config.setPublishRateInBytes(100L);
        rg1Config.setPublishRateInMsgs(200);
        rg1Config.setDispatchRateInBytes(40000L);
        rg1Config.setDispatchRateInMsgs(500);

        resourceGroupService.resourceGroupCreate(rg1Name, rg1Config);
        ResourceGroup rg1Ref = resourceGroupService.resourceGroupGet(rg1Name);

        // Verify initial publish limiter values
        ResourceGroupPublishLimiter publishLimiter = rg1Ref.getResourceGroupPublishLimiter();
        Assert.assertEquals(publishLimiter.getResourceGroupPublishValues().bytes, 100L);
        Assert.assertEquals(publishLimiter.getResourceGroupPublishValues().messages, 200);

        // Verify initial dispatch limiter values
        ResourceGroupDispatchLimiter dispatchLimiter = rg1Ref.getResourceGroupDispatchLimiter();
        Assert.assertEquals(dispatchLimiter.getDispatchRateOnByte(), 40000L);
        Assert.assertEquals(dispatchLimiter.getDispatchRateOnMsg(), 500);

        // Simulate local usage
        ResourceUsage localUsage = new ResourceUsage();
        // Local dispatch usage
        localUsage.setDispatch().setBytesPerPeriod(100).setMessagesPerPeriod(200);
        // Local publish usage
        localUsage.setPublish().setBytesPerPeriod(50).setMessagesPerPeriod(150);

        // Simulate remote usage
        ResourceUsage remoteUsage = new ResourceUsage();
        // Remote dispatch usage
        remoteUsage.setDispatch().setBytesPerPeriod(500).setMessagesPerPeriod(800);
        // Remote publish usage
        remoteUsage.setPublish().setBytesPerPeriod(250).setMessagesPerPeriod(600);

        // Report usages
        rg1Ref.getUsageFromMonitoredEntity(remoteUsage, "pulsar://broker-2:6650");
        rg1Ref.getUsageFromMonitoredEntity(localUsage, pulsar.getBrokerServiceUrl());

        // Calculate publish quota
        // Global limits: messages = 200, bytes = 100
        // Usage:
        //  - Local: messages = 150, bytes = 50
        // - Remote: messages = 600, bytes = 250
        // Quota:
        // - Messages: 150 / (150 + 600) * 200 ≈ 40
        // - Bytes: 50 / (50 + 250) * 100 ≈ 16
        resourceGroupService.calculateQuotaByMonClass(rg1Name, rg1Ref, ResourceGroupMonitoringClass.Publish);
        publishLimiter = rg1Ref.getResourceGroupPublishLimiter();
        Assert.assertEquals(publishLimiter.getResourceGroupPublishValues().bytes, 16);
        Assert.assertEquals(publishLimiter.getResourceGroupPublishValues().messages, 40);

        // Calculate dispatch quota
        // Global limits: messages = 500, bytes = 40000
        // Usage:
        // - Local: messages = 200, bytes = 100
        // - Remote: messages = 800, bytes = 500
        // Quota:
        // - Messages: 200 / (200 + 800) * 500 = 100
        // - Bytes: 100 / (100 + 500) * 40000 ≈ 6666
        resourceGroupService.calculateQuotaByMonClass(rg1Name, rg1Ref, ResourceGroupMonitoringClass.Dispatch);
        dispatchLimiter = rg1Ref.getResourceGroupDispatchLimiter();
        Assert.assertEquals(dispatchLimiter.getDispatchRateOnByte(), 6666);
        Assert.assertEquals(dispatchLimiter.getDispatchRateOnMsg(), 100);
    }

    @Test
    public void testReplicationDispatchQuotaCalculation() throws PulsarAdminException {
        ResourceUsageTransportManager transportManager = mock(ResourceUsageTransportManager.class);
        ResourceGroupService resourceGroupService = new ResourceGroupService(
                pulsar, TimeUnit.HOURS, transportManager, new ResourceQuotaCalculatorImpl(pulsar));

        String rgName = UUID.randomUUID().toString();
        org.apache.pulsar.common.policies.data.ResourceGroup rgConfig =
                new org.apache.pulsar.common.policies.data.ResourceGroup();
        rgConfig.setReplicationDispatchRateInBytes(2000L);
        rgConfig.setReplicationDispatchRateInMsgs(400L);

        Map<String, DispatchRate> replicatorDispatchRateMap = new HashMap<>();
        replicatorDispatchRateMap.put(getReplicatorDispatchRateLimiterKey("r1"),
                DispatchRate.builder().dispatchThrottlingRateInByte(1000).dispatchThrottlingRateInMsg(300).build());
        replicatorDispatchRateMap.put(getReplicatorDispatchRateLimiterKey("r3"),
                DispatchRate.builder().dispatchThrottlingRateInByte(500).dispatchThrottlingRateInMsg(100).build());
        rgConfig.setReplicatorDispatchRate(replicatorDispatchRateMap);

        resourceGroupService.resourceGroupCreate(rgName, rgConfig);
        ResourceGroup rg = resourceGroupService.resourceGroupGet(rgName);

        Map<String, AtomicReference<ResourceGroupDispatchLimiter>> limiters = new HashMap<>();
        for (String cluster : Lists.newArrayList("r1", "r2", "r3", "r4")) {
            AtomicReference<ResourceGroupDispatchLimiter> ref = new AtomicReference<>();
            rg.registerReplicatorDispatchRateLimiter(cluster, ref::set);
            limiters.put(cluster, ref);
        }

        // Local usage
        ResourceUsage local = new ResourceUsage();
        local.addReplicator().setRemoteCluster("r1").setNetworkUsage().setBytesPerPeriod(100).setMessagesPerPeriod(100);
        local.addReplicator().setRemoteCluster("r2").setNetworkUsage().setBytesPerPeriod(1400).setMessagesPerPeriod(90);
        local.addReplicator().setRemoteCluster("r3").setNetworkUsage().setBytesPerPeriod(300).setMessagesPerPeriod(50);
        local.addReplicator().setRemoteCluster("r4").setNetworkUsage().setBytesPerPeriod(100).setMessagesPerPeriod(10);
        local.addReplicator().setRemoteCluster("r5").setNetworkUsage().setBytesPerPeriod(1900)
                .setMessagesPerPeriod(100);

        // Remote usage
        ResourceUsage remote = new ResourceUsage();
        remote.addReplicator().setRemoteCluster("r1").setNetworkUsage().setBytesPerPeriod(50).setMessagesPerPeriod(20);
        remote.addReplicator().setRemoteCluster("r2").setNetworkUsage().setBytesPerPeriod(400)
                .setMessagesPerPeriod(280);
        remote.addReplicator().setRemoteCluster("r3").setNetworkUsage().setBytesPerPeriod(100).setMessagesPerPeriod(50);
        remote.addReplicator().setRemoteCluster("r4").setNetworkUsage().setBytesPerPeriod(200).setMessagesPerPeriod(80);
        remote.addReplicator().setRemoteCluster("r5").setNetworkUsage().setBytesPerPeriod(100).setMessagesPerPeriod(40);

        rg.getUsageFromMonitoredEntity(remote, "pulsar://broker-remote");
        rg.getUsageFromMonitoredEntity(local, pulsar.getBrokerServiceUrl());

        resourceGroupService.calculateQuotaByMonClass(rgName, rg, ResourceGroupMonitoringClass.ReplicationDispatch);

        // r1 (specific)
        // Global limits: 1000 bytes, 300 messages
        // Local usage: 100 B / 100 M
        // Remote usage: 50 B / 20 M
        // Quota calculation:
        // 100 / (100 + 50) * 1000 = 666.67 (≈ 666) B
        // 100 / (100 + 20) * 300 = 250 (M)
        Assert.assertEquals(limiters.get("r1").get().getDispatchRateOnByte(), 666);
        Assert.assertEquals(limiters.get("r1").get().getDispatchRateOnMsg(), 250);

        // r3 (specific)
        // Global limits: 500 bytes, 100 messages
        // Local usage: 300 B / 50 M
        // Remote usage: 100 B / 50 M
        // Quota calculation:
        // 300 / (300 + 100) * 500 = 375 (B)
        // 50 / (50 + 50) * 100 = 50 (M)
        Assert.assertEquals(limiters.get("r3").get().getDispatchRateOnByte(), 375);
        Assert.assertEquals(limiters.get("r3").get().getDispatchRateOnMsg(), 50);

        // r2, r4 (global)
        // Local usage:
        // r2: 1400 B / 90 M
        // r4: 100 B / 10 M
        // r5: 1900 B / 100 M
        // Remote usage:
        // r2: 400 B / 280 M
        // r4: 200 B / 80 M
        // r5: 100 B / 40 M
        // Total usage:
        // r2: 1400 + 400 = 1800 B / 90 + 280 = 370 M
        // r4: 100 + 200 = 300 B / 10 + 80 = 90 M
        // r5: 1900 + 100 = 2000 B / 100 + 40 = 140 M

        // long totalBytesLocal = 1400 + 100 + 1900; // 3400
        // long totalMsgsLocal = 90 + 10 + 100; // 200
        // long totalBytes= 1800 + 300 + 2000; // 4100
        // long totalMsgs = 370 + 90 + 140;  // 600

        // Global limit: 2000 bytes, 400 messages
        // Quota calculation:
        // 3400 / 4100 * 2000 = 1658.54 (≈ 1658) B
        // 200 / 600 * 400 = 133.33 (≈ 133) M
        for (String cluster : Lists.newArrayList("r2", "r4")) {
            ResourceGroupDispatchLimiter limiter = limiters.get(cluster).get();
            Assert.assertNotNull(limiter);
            Assert.assertEquals(limiter.getDispatchRateOnByte(), 1658);
            Assert.assertEquals(limiter.getDispatchRateOnMsg(), 133);
        }
    }

    @Test
    public void testRemoteUsageMetricsUseCorrectMonitoringClass() throws PulsarAdminException {
        ResourceUsageTransportManager transportManager = mock(ResourceUsageTransportManager.class);
        ResourceGroupService resourceGroupService = new ResourceGroupService(
                pulsar, TimeUnit.HOURS, transportManager, new ResourceQuotaCalculatorImpl(pulsar));

        String rgName = UUID.randomUUID().toString();
        resourceGroupService.resourceGroupCreate(rgName, new org.apache.pulsar.common.policies.data.ResourceGroup());
        ResourceGroup rg = resourceGroupService.resourceGroupGet(rgName);
        String broker = "pulsar://broker-remote";
        String replicationCluster = "r1";

        double dispatchBytesBefore = ResourceGroup.getRgRemoteUsageByteCount(
                rgName, ResourceGroupMonitoringClass.Dispatch.name(), broker, "");
        double dispatchMessagesBefore = ResourceGroup.getRgRemoteUsageMessageCount(
                rgName, ResourceGroupMonitoringClass.Dispatch.name(), broker, "");
        double replicationBytesBefore = ResourceGroup.getRgRemoteUsageByteCount(
                rgName, ResourceGroupMonitoringClass.ReplicationDispatch.name(), broker, replicationCluster);
        double replicationMessagesBefore = ResourceGroup.getRgRemoteUsageMessageCount(
                rgName, ResourceGroupMonitoringClass.ReplicationDispatch.name(), broker, replicationCluster);
        double publishBytesBefore = ResourceGroup.getRgRemoteUsageByteCount(
                rgName, ResourceGroupMonitoringClass.Publish.name(), broker, "");
        double publishMessagesBefore = ResourceGroup.getRgRemoteUsageMessageCount(
                rgName, ResourceGroupMonitoringClass.Publish.name(), broker, "");

        ResourceUsage remote = new ResourceUsage();
        remote.setDispatch().setBytesPerPeriod(500).setMessagesPerPeriod(800);
        remote.addReplicator().setRemoteCluster(replicationCluster)
                .setNetworkUsage().setBytesPerPeriod(100).setMessagesPerPeriod(50);

        rg.getUsageFromMonitoredEntity(remote, broker);

        Assert.assertEquals(ResourceGroup.getRgRemoteUsageByteCount(
                rgName, ResourceGroupMonitoringClass.Dispatch.name(), broker, "") - dispatchBytesBefore, 500.0);
        Assert.assertEquals(ResourceGroup.getRgRemoteUsageMessageCount(
                rgName, ResourceGroupMonitoringClass.Dispatch.name(), broker, "") - dispatchMessagesBefore, 800.0);
        Assert.assertEquals(ResourceGroup.getRgRemoteUsageByteCount(
                rgName, ResourceGroupMonitoringClass.ReplicationDispatch.name(), broker, replicationCluster)
                - replicationBytesBefore, 100.0);
        Assert.assertEquals(ResourceGroup.getRgRemoteUsageMessageCount(
                rgName, ResourceGroupMonitoringClass.ReplicationDispatch.name(), broker, replicationCluster)
                - replicationMessagesBefore, 50.0);
        Assert.assertEquals(ResourceGroup.getRgRemoteUsageByteCount(
                rgName, ResourceGroupMonitoringClass.Publish.name(), broker, "") - publishBytesBefore, 0.0);
        Assert.assertEquals(ResourceGroup.getRgRemoteUsageMessageCount(
                rgName, ResourceGroupMonitoringClass.Publish.name(), broker, "") - publishMessagesBefore, 0.0);
    }

    private ResourceGroupService rgs;
    int numAnonymousQuotaCalculations;

    private static final Logger log = LoggerFactory.getLogger(ResourceGroupServiceTest.class);

    private static final int PUBLISH_INTERVAL_SECS = 500;

    private void prepareData() throws PulsarAdminException {
        admin.clusters().createCluster("test", ClusterData.builder().serviceUrl(pulsar.getWebServiceAddress()).build());
    }

    /**
     * Helper method to create a fresh ResourceGroupService instance for testing.
     * Each test should create its own instance to ensure isolation.
     */
    private ResourceGroupService createResourceGroupService() {
        return new ResourceGroupService(pulsar);
    }

    /**
     * Validates the lazy scheduling lifecycle and deterministic rescheduling of ResourceGroupService.
     * Asserts that:
     * 1) On cold start, and after creating a Resource Group (RG) without any attachments,
     * no periodic tasks are scheduled.
     * 2) Registering the first attachment (tenant or namespace) starts both periodic tasks.
     * 3) Updating the publish interval causes rescheduling
     * - calling aggregateResourceGroupLocalUsages() reschedules only the aggregation task;
     * - calling calculateQuotaForAllResourceGroups() reschedules only the quota-calculation task.
     * 4) When the last attachment is unregistered (i.e., no tenants or namespaces remain attached to any RG),
     * both periodic tasks are cancelled and their ScheduledFuture fields are cleared.
     */

    @Test(timeOut = 60000)
    public void testLazyStartStopAndReschedule() throws Exception {
        final String rgName = "rg-lazy";
        final NamespaceName ns = NamespaceName.get("t-lazy/ns-lazy");
        final int oldInterval = this.conf.getResourceUsageTransportPublishIntervalInSecs();

        try (ResourceGroupService rgs = createResourceGroupService()) {
            // Cold start: nothing scheduled
            Assert.assertNull(rgs.getAggregateLocalUsagePeriodicTask(),
                    "Aggregate task should be null on cold start.");
            Assert.assertNull(rgs.getCalculateQuotaPeriodicTask(),
                    "Quota task should be null on cold start.");

            // Create a resource group but do not attach yet. There should still be nothing scheduled.
            rgs.resourceGroupCreate(rgName, new org.apache.pulsar.common.policies.data.ResourceGroup());
            Assert.assertNull(rgs.getAggregateLocalUsagePeriodicTask(),
                    "Aggregate task should remain null without attachments.");
            Assert.assertNull(rgs.getCalculateQuotaPeriodicTask(),
                    "Quota task should remain null without attachments.");

            // Attach a namespace. Both schedulers must start.
            rgs.registerNameSpace(rgName, ns);
            Assert.assertNotNull(rgs.getAggregateLocalUsagePeriodicTask(),
                    "Aggregate task should start on first attachment.");
            Assert.assertNotNull(rgs.getCalculateQuotaPeriodicTask(),
                    "Quota task should start on first attachment.");
            Assert.assertFalse(rgs.getAggregateLocalUsagePeriodicTask().isCancelled(),
                    "Aggregate task should be running.");
            Assert.assertFalse(rgs.getCalculateQuotaPeriodicTask().isCancelled(),
                    "Quota task should be running.");

            // Capture current scheduled futures
            java.util.concurrent.ScheduledFuture<?> oldAgg = rgs.getAggregateLocalUsagePeriodicTask();
            java.util.concurrent.ScheduledFuture<?> oldCalc = rgs.getCalculateQuotaPeriodicTask();

            // An invalid interval already in the metadata store must not cancel either task.
            this.conf.setResourceUsageTransportPublishIntervalInSecs(0);
            rgs.aggregateResourceGroupLocalUsages();
            rgs.calculateQuotaForAllResourceGroups();
            Assert.assertSame(rgs.getAggregateLocalUsagePeriodicTask(), oldAgg);
            Assert.assertSame(rgs.getCalculateQuotaPeriodicTask(), oldCalc);
            Assert.assertFalse(oldAgg.isDone());
            Assert.assertFalse(oldCalc.isDone());

            // Change publish interval dynamically
            int newPeriod = oldInterval + 1;
            this.conf.setResourceUsageTransportPublishIntervalInSecs(newPeriod);

            // Trigger aggregate reschedule
            rgs.aggregateResourceGroupLocalUsages();
            java.util.concurrent.ScheduledFuture<?> midAgg = rgs.getAggregateLocalUsagePeriodicTask();
            java.util.concurrent.ScheduledFuture<?> midCalc = rgs.getCalculateQuotaPeriodicTask();

            Assert.assertNotSame(midAgg, oldAgg, "Aggregate task should be rescheduled with a new future.");
            Assert.assertTrue(oldAgg.isCancelled(), "Old aggregate task should be cancelled on reschedule.");
            Assert.assertSame(midCalc, oldCalc, "Quota task should not be rescheduled by aggregate path.");
            Assert.assertFalse(oldCalc.isCancelled(),
                    "Old quota task should still be active before its own reschedule.");
            Assert.assertFalse(midAgg.isCancelled(), "New aggregate task should be active.");

            // Now trigger calculate reschedule
            rgs.calculateQuotaForAllResourceGroups();
            java.util.concurrent.ScheduledFuture<?> newAgg = rgs.getAggregateLocalUsagePeriodicTask();
            java.util.concurrent.ScheduledFuture<?> newCalc = rgs.getCalculateQuotaPeriodicTask();

            Assert.assertSame(newAgg, midAgg,
                    "Aggregate task was already rescheduled. Future should remain the same.");
            Assert.assertNotSame(newCalc, oldCalc, "Quota task should be rescheduled with a new future.");
            Assert.assertTrue(oldCalc.isCancelled(), "Old quota task should be cancelled on its reschedule.");
            Assert.assertFalse(newCalc.isCancelled(), "New quota task should be active.");

            // Detach the last attachment. Schedulers must stop and futures should be cleared.
            rgs.unRegisterNameSpace(rgName, ns);
            Assert.assertNull(rgs.getAggregateLocalUsagePeriodicTask(),
                    "Aggregate task should be cleared after last detach.");
            Assert.assertNull(rgs.getCalculateQuotaPeriodicTask(),
                    "Quota task should be cleared after last detach.");

            // Cleanup resource group
            rgs.resourceGroupDelete(rgName);
            Assert.assertEquals(rgs.getNumResourceGroups(), 0, "Resource group should be deleted.");
        } finally {
            this.conf.setResourceUsageTransportPublishIntervalInSecs(oldInterval);
        }
    }

    /**
     * Verifies that creating a ResourceGroup without tenant or namespace attachments
     * does NOT trigger scheduler initialization. This ensures the lazy-start optimization
     * correctly avoids unnecessary overhead when ResourceGroups are configured but unused.
     */
    @Test(timeOut = 60000)
    public void testNoStartOnRGCreateOnly() throws Exception {
        final String rg = "rg-create-only";
        final int oldInterval = this.conf.getResourceUsageTransportPublishIntervalInSecs();

        try (ResourceGroupService rgs = createResourceGroupService()) {
            // No tasks at cold start
            Assert.assertNull(rgs.getAggregateLocalUsagePeriodicTask(),
                    "Aggregate task should be null at cold start.");
            Assert.assertNull(rgs.getCalculateQuotaPeriodicTask(), "Quota task should be null at cold start.");

            // Create resource group without attachments. There should still be nothing scheduled.
            rgs.resourceGroupCreate(rg, new org.apache.pulsar.common.policies.data.ResourceGroup());
            Assert.assertNull(rgs.getAggregateLocalUsagePeriodicTask(),
                    "Aggregate task should remain null without attachments.");
            Assert.assertNull(rgs.getCalculateQuotaPeriodicTask(),
                    "Quota task should remain null without attachments.");

            // Calling periodic methods directly must not create schedulers
            rgs.aggregateResourceGroupLocalUsages();
            rgs.calculateQuotaForAllResourceGroups();
            Assert.assertNull(rgs.getAggregateLocalUsagePeriodicTask(),
                    "Aggregate task should remain null after direct calls.");
            Assert.assertNull(rgs.getCalculateQuotaPeriodicTask(),
                    "Quota task should remain null after direct calls.");

            // Dynamic config while stopped must not trigger scheduling
            this.conf.setResourceUsageTransportPublishIntervalInSecs(oldInterval + 7);
            rgs.aggregateResourceGroupLocalUsages();
            rgs.calculateQuotaForAllResourceGroups();
            Assert.assertNull(rgs.getAggregateLocalUsagePeriodicTask(),
                    "Aggregate task should remain null after config change while stopped.");
            Assert.assertNull(rgs.getCalculateQuotaPeriodicTask(),
                    "Quota task should remain null after config change while stopped.");

            // Cleanup resource group
            rgs.resourceGroupDelete(rg);
            Assert.assertEquals(rgs.getNumResourceGroups(), 0, "Resource group should be deleted.");
        } finally {
            this.conf.setResourceUsageTransportPublishIntervalInSecs(oldInterval);
        }
    }

    /**
     * Validates that attaching a tenant (without namespace attachment) to a ResourceGroup
     * triggers scheduler initialization, and that detaching the last tenant stops the schedulers.
     */
    @Test(timeOut = 60000)
    public void testStartOnTenantAttachment() throws Exception {
        final String rg = "rg-tenant-only";
        final String tenant = "t-attach";
        final int oldInterval = conf.getResourceUsageTransportPublishIntervalInSecs();

        // A stored override may already be invalid when the service starts.
        conf.setResourceUsageTransportPublishIntervalInSecs(-1);
        try (ResourceGroupService rgs = createResourceGroupService()) {
            rgs.resourceGroupCreate(rg, new org.apache.pulsar.common.policies.data.ResourceGroup());
            rgs.registerTenant(rg, tenant);

            Assert.assertNotNull(rgs.getAggregateLocalUsagePeriodicTask(),
                    "Aggregate task should start on first tenant attachment.");
            Assert.assertNotNull(rgs.getCalculateQuotaPeriodicTask(),
                    "Quota task should start on first tenant attachment.");
            Assert.assertFalse(rgs.getAggregateLocalUsagePeriodicTask().isCancelled(),
                    "Aggregate task should be running.");
            Assert.assertFalse(rgs.getCalculateQuotaPeriodicTask().isCancelled(),
                    "Quota task should be running.");

            // Detach and ensure schedulers stop
            rgs.unRegisterTenant(rg, tenant);
            Assert.assertNull(rgs.getAggregateLocalUsagePeriodicTask(),
                    "Aggregate task should be cleared after last detach.");
            Assert.assertNull(rgs.getCalculateQuotaPeriodicTask(),
                    "Quota task should be cleared after last detach.");

            rgs.resourceGroupDelete(rg);
            Assert.assertEquals(rgs.getNumResourceGroups(), 0, "Resource group should be deleted.");
        } finally {
            conf.setResourceUsageTransportPublishIntervalInSecs(oldInterval);
        }
    }

    /**
     * Tests scheduler lifecycle when a ResourceGroup has both tenant and namespace attachments.
     * Verifies that schedulers remain active as long as ANY attachment exists, and only stop
     * when the last attachment (tenant or namespace) is removed.
     */
    @Test(timeOut = 60000)
    public void testStopOnLastDetachWithMixedRefs() throws Exception {
        final String rg = "rg-mixed";
        final String tenant = "t-mixed";
        final NamespaceName ns = NamespaceName.get("t-mixed/ns1");

        try (ResourceGroupService rgs = createResourceGroupService()) {
            rgs.resourceGroupCreate(rg, new org.apache.pulsar.common.policies.data.ResourceGroup());

            // Attach both a tenant and a namespace
            rgs.registerTenant(rg, tenant);
            rgs.registerNameSpace(rg, ns);

            Assert.assertNotNull(rgs.getAggregateLocalUsagePeriodicTask(), "Aggregate task should be started.");
            Assert.assertNotNull(rgs.getCalculateQuotaPeriodicTask(), "Quota task should be started.");

            // Remove one reference. Tasks should still be present.
            rgs.unRegisterTenant(rg, tenant);
            Assert.assertNotNull(rgs.getAggregateLocalUsagePeriodicTask(),
                    "Aggregate task should remain with remaining namespace attachment.");
            Assert.assertNotNull(rgs.getCalculateQuotaPeriodicTask(),
                    "Quota task should remain with remaining namespace attachment.");

            // Remove last reference. Tasks should stop.
            rgs.unRegisterNameSpace(rg, ns);
            Assert.assertNull(rgs.getAggregateLocalUsagePeriodicTask(),
                    "Aggregate task should be cleared after last detach.");
            Assert.assertNull(rgs.getCalculateQuotaPeriodicTask(),
                    "Quota task should be cleared after last detach.");

            rgs.resourceGroupDelete(rg);
            Assert.assertEquals(rgs.getNumResourceGroups(), 0, "Resource group should be deleted.");
        }
    }

    /**
     * Ensures that dynamic configuration changes to the publish interval do NOT cause
     * scheduler initialization when no attachments exist. This validates the guard logic
     * that prevents spurious rescheduling attempts on stopped schedulers.
     */
    @Test(timeOut = 60000)
    public void testNoRescheduleWhenStopped() throws Exception {
        final int oldInterval = this.conf.getResourceUsageTransportPublishIntervalInSecs();

        try (ResourceGroupService rgs = createResourceGroupService()) {
            // Ensure stopped state
            Assert.assertNull(rgs.getAggregateLocalUsagePeriodicTask(), "Aggregate task should be null.");
            Assert.assertNull(rgs.getCalculateQuotaPeriodicTask(), "Quota task should be null.");

            // Change interval while stopped
            this.conf.setResourceUsageTransportPublishIntervalInSecs(oldInterval + 13);

            // Call both periodic methods directly. Futures must remain null.
            rgs.aggregateResourceGroupLocalUsages();
            rgs.calculateQuotaForAllResourceGroups();
            Assert.assertNull(rgs.getAggregateLocalUsagePeriodicTask(), "Aggregate task should remain null.");
            Assert.assertNull(rgs.getCalculateQuotaPeriodicTask(), "Quota task should remain null.");
        } finally {
            this.conf.setResourceUsageTransportPublishIntervalInSecs(oldInterval);
        }
    }


    /**
     * resourceGroupDelete() clears the publish limiter of the group before it removes the group from the map. The
     * periodic quota calculation must not fail with a NullPointerException when it visits the group in that window.
     */
    @Test
    public void testQuotaCalculationSkipsResourceGroupBeingDeleted() throws Exception {
        final String deletingRgName = "rg-being-deleted";
        final String holderRgName = "rg-holder";
        final String holderTenantName = "holder-tenant";

        // The periodic calculation only runs while some tenant or namespace uses a resource group.
        rgs.resourceGroupCreate(holderRgName, new org.apache.pulsar.common.policies.data.ResourceGroup());
        rgs.registerTenant(holderRgName, holderTenantName);
        rgs.resourceGroupCreate(deletingRgName, new org.apache.pulsar.common.policies.data.ResourceGroup());
        try (TestLogAppender appender = TestLogAppender.create(ResourceGroupService.class)) {
            // The state of a group between the two first statements of resourceGroupDelete().
            rgs.getResourceGroupInternal(deletingRgName).resourceGroupPublishLimiter = null;

            rgs.calculateQuotaForAllResourceGroups();

            final List<String> errors = appender.getEvents().stream()
                    .filter(e -> ResourceGroupService.class.getName().equals(e.getLoggerName()))
                    .filter(e -> e.getLevel().isMoreSpecificThan(Level.ERROR))
                    .map(e -> e.getMessage().getFormattedMessage() + "; exception="
                            + e.getThrown())
                    .collect(Collectors.toList());
            Assert.assertTrue(errors.isEmpty(), "The quota calculation failed: " + errors);
        } finally {
            rgs.resourceGroupDelete(deletingRgName);
            rgs.unRegisterTenant(holderRgName, holderTenantName);
            rgs.resourceGroupDelete(holderRgName);
        }
    }

}
