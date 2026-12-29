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

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import io.prometheus.client.Collector;
import io.prometheus.client.CollectorRegistry;
import java.util.Collections;
import java.util.Set;
import java.util.TreeSet;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.qos.MonotonicClock;
import org.apache.pulsar.broker.resourcegroup.ResourceGroup.BytesAndMessagesCount;
import org.apache.pulsar.broker.resourcegroup.ResourceGroup.ResourceGroupMonitoringClass;
import org.apache.pulsar.broker.resources.NamespaceResources;
import org.apache.pulsar.broker.resources.PulsarResources;
import org.apache.pulsar.broker.resources.ResourceGroupResources;
import org.apache.pulsar.broker.resources.TenantResources;
import org.apache.pulsar.broker.service.resource.usage.ResourceUsage;
import org.apache.pulsar.common.naming.NamespaceName;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.metadata.api.MetadataStore;
import org.testng.Assert;
import org.testng.annotations.Test;

/**
 * Verifies that deleting a resource group removes the per-group Prometheus counter series (labeled with the
 * resource group name) from the registry, instead of leaving frozen series of a group that no longer exists
 * (issue #28181). The test-only getters in {@link ResourceGroupService} create the series again when they read
 * a counter through {@code labels(...)}, so this test looks at the Prometheus registry directly.
 */
public class ResourceGroupDeleteMetricsCleanupTest {

    // The per-group counters of ResourceGroupService and ResourceGroup that carry a ResourceGroup label.
    private static final Set<String> EXPECTED_COUNTERS = Set.of(
            "pulsar_resource_group_calculated_bytes_quota",
            "pulsar_resource_group_calculated_messages_quota",
            "pulsar_resource_group_bytes_used",
            "pulsar_resource_group_messages_used",
            "pulsar_resource_group_updates",
            "pulsar_resource_group_tenant_registers",
            "pulsar_resource_group_tenant_unregisters",
            "pulsar_resource_group_namespace_registers",
            "pulsar_resource_group_namespace_unregisters",
            "pulsar_resource_group_topic_registers",
            "pulsar_resource_group_topic_unregisters",
            "pulsar_resource_group_local_usage_reported");

    // The per-group gauges of this branch: the values of the quotas and of the usage reported by remote brokers.
    private static final Set<String> EXPECTED_GAUGES = Set.of(
            "pulsar_resource_group_calculated_bytes_quota_gauge",
            "pulsar_resource_group_calculated_messages_quota_gauge",
            "pulsar_resource_group_remote_usage_bytes_used_gauge",
            "pulsar_resource_group_remote_usage_messages_used_gauge");

    @Test
    public void testResourceGroupDeleteRemovesCounterSeries() throws Exception {
        final String rgName = "rgMetricsCleanup-" + UUID.randomUUID();
        final String tenant = "tenant-" + rgName;
        final NamespaceName namespace = NamespaceName.get(tenant, "ns");
        final ResourceGroupService rgs = newServiceWithMockedPulsar();
        try {
            final org.apache.pulsar.common.policies.data.ResourceGroup rgConfig = newRGConfig();

            rgs.resourceGroupCreate(rgName, rgConfig);
            rgs.resourceGroupUpdate(rgName, rgConfig);
            final TopicName topic = TopicName.get("persistent", tenant, namespace.getLocalName(), "topic");
            rgs.registerTenant(rgName, tenant);
            rgs.registerNameSpace(rgName, namespace);
            rgs.registerTopic(rgName, topic);

            final BytesAndMessagesCount usage = new BytesAndMessagesCount();
            usage.bytes = 100;
            usage.messages = 1;
            rgs.incrementUsage(tenant, namespace.getLocalName(), topic.toString(),
                    ResourceGroupMonitoringClass.Publish, usage, null);
            rgs.calculateQuotaForAllResourceGroups();
            // A usage report of a remote broker, as the transport manager delivers it
            final ResourceUsage report = new ResourceUsage();
            report.setPublish();
            rgs.getNamespaceResourceGroup(namespace)
                    .rgResourceUsageListener("pulsar://remote-broker.test:8080", report);

            rgs.unRegisterTopic(topic);
            rgs.unRegisterNameSpace(rgName, namespace);
            rgs.unRegisterTenant(rgName, tenant);

            // Sanity check: while the group exists, every per-group counter and gauge has a series for it.
            Assert.assertEquals(exportedSeriesForGroup(rgName, Collector.Type.COUNTER), EXPECTED_COUNTERS);
            Assert.assertEquals(exportedSeriesForGroup(rgName, Collector.Type.GAUGE), EXPECTED_GAUGES);

            rgs.resourceGroupDelete(rgName);

            // After the group is deleted, no series with its ResourceGroup label remains.
            final Set<String> remaining = new TreeSet<>();
            remaining.addAll(exportedSeriesForGroup(rgName, Collector.Type.COUNTER));
            remaining.addAll(exportedSeriesForGroup(rgName, Collector.Type.GAUGE));
            Assert.assertTrue(remaining.isEmpty(),
                    "Series of the deleted resource group " + rgName + " are still exported: " + remaining);
        } finally {
            rgs.close();
        }
    }

    /**
     * Returns the names of all {@code pulsar_resource_group_*} metric families of the given type that currently
     * export a data point with the given ResourceGroup label value.
     */
    private static Set<String> exportedSeriesForGroup(String rgName, Collector.Type type) {
        final Set<String> series = new TreeSet<>();
        for (Collector.MetricFamilySamples family
                : Collections.list(CollectorRegistry.defaultRegistry.metricFamilySamples())) {
            if (family.type != type || !family.name.startsWith("pulsar_resource_group_")) {
                continue;
            }
            for (Collector.MetricFamilySamples.Sample sample : family.samples) {
                final int index = sample.labelNames.indexOf("ResourceGroup");
                if (index >= 0 && rgName.equals(sample.labelValues.get(index))) {
                    series.add(family.name);
                    break;
                }
            }
        }
        return series;
    }

    /**
     * Builds a {@link ResourceGroupService} on a mocked {@link PulsarService}: enough of the metadata-store
     * wiring for the config listeners to initialize against empty lists, and an executor that runs tasks
     * inline, so no broker or metadata store is needed for this test.
     */
    private static ResourceGroupService newServiceWithMockedPulsar() {
        final PulsarService pulsar = mock(PulsarService.class);
        when(pulsar.getConfiguration()).thenReturn(new ServiceConfiguration());
        when(pulsar.getMonotonicClock()).thenReturn(mock(MonotonicClock.class));

        final ScheduledExecutorService executor = mock(ScheduledExecutorService.class);
        doAnswer(invocation -> {
            invocation.getArgument(0, Runnable.class).run();
            return null;
        }).when(executor).execute(any(Runnable.class));
        when(pulsar.getExecutor()).thenReturn(executor);

        final PulsarResources resources = mock(PulsarResources.class);
        when(pulsar.getPulsarResources()).thenReturn(resources);

        final MetadataStore rgStore = mock(MetadataStore.class);
        final ResourceGroupResources rgResources = mock(ResourceGroupResources.class);
        when(rgResources.getStore()).thenReturn(rgStore);
        when(rgResources.listResourceGroupsAsync())
                .thenReturn(CompletableFuture.completedFuture(Collections.emptyList()));
        when(resources.getResourcegroupResources()).thenReturn(rgResources);

        final MetadataStore nsStore = mock(MetadataStore.class);
        final NamespaceResources nsResources = mock(NamespaceResources.class);
        when(nsResources.getStore()).thenReturn(nsStore);
        when(resources.getNamespaceResources()).thenReturn(nsResources);

        final TenantResources tenantResources = mock(TenantResources.class);
        when(tenantResources.listTenantsAsync())
                .thenReturn(CompletableFuture.completedFuture(Collections.emptyList()));
        when(resources.getTenantResources()).thenReturn(tenantResources);

        final ResourceQuotaCalculator unusedQuotaCalculator = new ResourceQuotaCalculator() {
            @Override
            public boolean needToReportLocalUsage(long currentBytesUsed, long lastReportedBytes,
                                                  long currentMessagesUsed, long lastReportedMessages,
                                                  long lastReportTimeMSecsSinceEpoch) {
                return false;
            }

            @Override
            public long computeLocalQuota(long confUsage, long myUsage, long[] allUsages) {
                return 0;
            }
        };
        return new ResourceGroupService(pulsar, TimeUnit.MILLISECONDS, mock(ResourceUsageTopicTransportManager.class),
                unusedQuotaCalculator);
    }

    private static org.apache.pulsar.common.policies.data.ResourceGroup newRGConfig() {
        final org.apache.pulsar.common.policies.data.ResourceGroup config =
                new org.apache.pulsar.common.policies.data.ResourceGroup();
        config.setPublishRateInMsgs(0);
        config.setPublishRateInBytes(0L);
        config.setDispatchRateInMsgs(0);
        config.setDispatchRateInBytes(0L);
        return config;
    }
}
