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

import static org.apache.pulsar.common.util.Runnables.catchingAndLoggingThrowables;
import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.google.common.annotations.VisibleForTesting;
import io.prometheus.client.Counter;
import io.prometheus.client.Gauge;
import io.prometheus.client.SimpleCollector;
import io.prometheus.client.Summary;
import io.prometheus.client.Summary.Child.Value;
import io.prometheus.client.Summary.Timer;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArraySet;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;
import java.util.stream.Collectors;
import lombok.Getter;
import lombok.val;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.resourcegroup.ResourceGroup.BytesAndMessagesCount;
import org.apache.pulsar.broker.resourcegroup.ResourceGroup.ResourceGroupMonitoringClass;
import org.apache.pulsar.broker.resourcegroup.ResourceGroup.ResourceGroupRefTypes;
import org.apache.pulsar.broker.service.BrokerService;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.common.naming.NamespaceName;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.policies.data.DispatchRate;
import org.apache.pulsar.common.policies.data.TopicStats;
import org.apache.pulsar.common.policies.data.stats.TopicStatsImpl;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The <code>ResourceGroupService</code> contains APIs to manipulate resource groups. It is assumed that there is a
 * single instance of the ResourceGroupService on each broker.
 * The control plane operations are somewhat stringent, and throw exceptions if (for instance) the op refers to a
 * resource group which does not exist.
 * The data plane operations (e.g., increment stats) throw exceptions as a last resort; if (e.g.) increment stats
 * refers to a non-existent resource group, the stats are quietly not incremented.
 *
 * @see PulsarService
 */
public class ResourceGroupService implements AutoCloseable{
    /**
     * Default constructor.
     */
    public ResourceGroupService(PulsarService pulsar) {
        this.pulsar = pulsar;
        this.timeUnitScale = TimeUnit.SECONDS;
        this.quotaCalculator = new ResourceQuotaCalculatorImpl(pulsar);
        this.resourceUsageTransportManagerMgr = pulsar.getResourceUsageTransportManager();
        this.rgConfigListener = new ResourceGroupConfigListener(this, pulsar);
        this.initialize();
    }

    // For testing only.
    @VisibleForTesting
    public ResourceGroupService(PulsarService pulsar, TimeUnit timescale,
                                ResourceUsageTransportManager transportMgr,
                                ResourceQuotaCalculator quotaCalc) {
        this.pulsar = pulsar;
        this.timeUnitScale = timescale;
        this.resourceUsageTransportManagerMgr = transportMgr;
        this.quotaCalculator = quotaCalc;
        this.rgConfigListener = new ResourceGroupConfigListener(this, pulsar);
        this.initialize();
    }

    protected enum ResourceGroupOpStatus {
        OK,
        Exists,
        DoesNotExist,
        NotSupported
    }

    // Types of RG-usage stats that UTs may ask for
    protected enum ResourceGroupUsageStatsType {
        Cumulative,   // Cumulative usage, since the RG was instantiated
        LocalSinceLastReported,  // Incremental usage since last report to the transport-manager
        ReportFromTransportMgr   // Last reported stats for this broker, as provided by transport-manager
    }

    /**
     * Create RG.
     *
     * @throws if RG with that name already exists.
     */
    public void resourceGroupCreate(String rgName, org.apache.pulsar.common.policies.data.ResourceGroup rgConfig)
            throws PulsarAdminException {
        this.checkRGCreateParams(rgName, rgConfig);
        ResourceGroup rg = new ResourceGroup(this, rgName, rgConfig);
        resourceGroupsMap.put(rgName, rg);
    }

    /**
     * Create RG, with non-default functions for resource-usage transport-manager.
     *
     * @throws if RG with that name already exists (even if the resource usage handlers are different).
     */
    public void resourceGroupCreate(String rgName,
                                    org.apache.pulsar.common.policies.data.ResourceGroup rgConfig,
                                    ResourceUsagePublisher rgPublisher,
                                    ResourceUsageConsumer rgConsumer) throws PulsarAdminException {
        this.checkRGCreateParams(rgName, rgConfig);
        ResourceGroup rg = new ResourceGroup(this, rgName, rgConfig, rgPublisher, rgConsumer);
        resourceGroupsMap.put(rgName, rg);
    }

    /**
     * Get a copy of the RG with the given name.
     */
    public ResourceGroup resourceGroupGet(String resourceGroupName) {
        return this.getResourceGroupInternal(resourceGroupName);
    }

    /**
     * Update RG.
     *
     * @throws if RG with that name does not exist.
     */
    public void resourceGroupUpdate(String rgName, org.apache.pulsar.common.policies.data.ResourceGroup rgConfig)
            throws PulsarAdminException {
        if (rgConfig == null) {
            throw new IllegalArgumentException("ResourceGroupUpdate: Invalid null ResourceGroup config");
        }

        ResourceGroup rg = this.getResourceGroupInternal(rgName);
        if (rg == null) {
            throw new PulsarAdminException("Resource group does not exist: " + rgName);
        }
        if (!rg.updateResourceGroup(rgConfig)) {
            // The group is being deleted concurrently.
            throw new PulsarAdminException("Resource group does not exist: " + rgName);
        }
        rgUpdates.labels(rgName).inc();
    }

    public Set<String> resourceGroupGetAll() {
        return resourceGroupsMap.keySet();
    }

    public void checkResourceGroupInUse(String name) throws PulsarAdminException {
        ResourceGroup rg = this.getResourceGroupInternal(name);
        if (rg == null) {
            return;
        }
        long tenantRefCount = rg.getResourceGroupNumOfTenantRefs();
        long nsRefCount = rg.getResourceGroupNumOfNSRefs();
        long topicRefCount = rg.getResourceGroupNumOfTopicRefs();
        if ((tenantRefCount + nsRefCount + topicRefCount) > 0) {
            String errMesg = "Resource group " + name + " still has " + tenantRefCount + " tenant refs";
            errMesg += " and " + nsRefCount + " namespace refs on it";
            errMesg += " and " + topicRefCount + " topic refs on it";
            throw new PulsarAdminException(errMesg);
        }
    }

    /**
     * Delete RG.
     *
     * @throws if RG with that name does not exist, or if the RG exists but is still in use.
     */
    public void resourceGroupDelete(String name) throws PulsarAdminException {
        ResourceGroup rg = this.getResourceGroupInternal(name);
        if (rg == null) {
            throw new PulsarAdminException("Resource group does not exist: " + name);
        }
        checkResourceGroupInUse(name);
        try {
            rg.close();
        } catch (Exception e) {
            log.warn("Failed to close resource group {}", rg.getID(), e);
        }

        rg.markDeleted();
        rg.resourceGroupPublishLimiter = null;
        resourceGroupsMap.remove(name);
        rg.removeRemoteUsageMetrics();
        removeMetricSeries(name);
    }

    /**
     * Removes the series of the deleted resource group from the static counters. A child created by
     * {@code labels(...)} stays registered (and exported) until it is removed explicitly, so otherwise the
     * series of a deleted group would be exported with their last value for the lifetime of the JVM.
     */
    private static void removeMetricSeries(String rgName) {
        // This branch also has the quota gauges and the counters of the topic registrations.
        for (SimpleCollector<?> metric : new SimpleCollector<?>[] {rgCalculatedQuotaBytes,
                rgCalculatedQuotaBytesGauge, rgCalculatedQuotaMessages, rgCalculatedQuotaMessagesGauge,
                rgLocalUsageBytes, rgLocalUsageMessages, rgUpdates, rgTenantRegisters, rgTenantUnRegisters,
                rgNamespaceRegisters, rgNamespaceUnRegisters, rgTopicRegisters, rgTopicUnRegisters}) {
            ResourceGroup.removeSeriesOfResourceGroup(metric, rgName);
        }
        ResourceGroup.removeLocalUsageReportMetrics(rgName);
    }

    /**
     * Get the current number of RGs. For testing.
     */
    protected long getNumResourceGroups() {
        return resourceGroupsMap.mappingCount();
    }

    /**
     * Registers a tenant as a user of a resource group.
     *
     * @param resourceGroupName
     * @param tenantName
     * @throws if the RG does not exist, or if the NS already references the RG.
     */
    public void registerTenant(String resourceGroupName, String tenantName) throws PulsarAdminException {
        ResourceGroup rg = checkResourceGroupExists(resourceGroupName);

        // Check that the tenant-name doesn't already have a RG association.
        // [If it does, that should be unregistered before putting a different association.]
        ResourceGroup oldRG = this.tenantToRGsMap.get(tenantName);
        if (oldRG != null) {
            String errMesg = "Tenant " + tenantName + " already references a resource group: " + oldRG.getID();
            throw new PulsarAdminException(errMesg);
        }

        ResourceGroupOpStatus status = rg.registerUsage(tenantName, ResourceGroupRefTypes.Tenants, true,
                this.resourceUsageTransportManagerMgr);
        if (status == ResourceGroupOpStatus.Exists) {
            String errMesg = "Tenant " + tenantName + " already references the resource group " + resourceGroupName;
            errMesg += "; this is unexpected";
            throw new PulsarAdminException(errMesg);
        }

        synchronized (schedulersLock) {
            // Associate this tenant name with the RG.
            this.tenantToRGsMap.put(tenantName, rg);
            rgTenantRegisters.labels(resourceGroupName).inc();

            // Ensure schedulers are started if this is the first registration.
            maybeStartSchedulers();
        }
    }

    /**
     * UnRegisters a tenant from a resource group.
     *
     * @param resourceGroupName
     * @param tenantName
     * @throws if the RG does not exist, or if the tenant does not references the RG yet.
     */
    public void unRegisterTenant(String resourceGroupName, String tenantName) throws PulsarAdminException {
        ResourceGroup rg = checkResourceGroupExists(resourceGroupName);

        ResourceGroupOpStatus status = rg.registerUsage(tenantName, ResourceGroupRefTypes.Tenants, false,
                this.resourceUsageTransportManagerMgr);
        if (status == ResourceGroupOpStatus.DoesNotExist) {
            String errMesg = "Tenant " + tenantName + " does not yet reference resource group " + resourceGroupName;
            throw new PulsarAdminException(errMesg);
        }

        synchronized (schedulersLock) {
            // Dissociate this tenant name from the RG.
            this.tenantToRGsMap.remove(tenantName, rg);
            rgTenantUnRegisters.labels(resourceGroupName).inc();

            // If this was the last registration (tenant or namespace), stop schedulers.
            maybeStopSchedulersIfIdle();
        }
    }

    /**
     * Registers a namespace as a user of a resource group.
     *
     * @param resourceGroupName
     * @param fqNamespaceName   (i.e., in "tenant/Namespace" format)
     * @throws if the RG does not exist, or if the NS already references the RG.
     */
    public void registerNameSpace(String resourceGroupName, NamespaceName fqNamespaceName) throws PulsarAdminException {
        ResourceGroup rg = checkResourceGroupExists(resourceGroupName);

        // Check that the NS-name doesn't already have a RG association.
        // [If it does, that should be unregistered before putting a different association.]
        ResourceGroup oldRG = this.namespaceToRGsMap.get(fqNamespaceName);
        if (oldRG != null) {
            String errMesg = "Namespace " + fqNamespaceName + " already references a resource group: " + oldRG.getID();
            throw new PulsarAdminException(errMesg);
        }

        ResourceGroupOpStatus status = rg.registerUsage(fqNamespaceName.toString(), ResourceGroupRefTypes.Namespaces,
                true, this.resourceUsageTransportManagerMgr);
        if (status == ResourceGroupOpStatus.Exists) {
            String errMesg = String.format("Namespace %s already references the target resource group %s",
                    fqNamespaceName, resourceGroupName);
            throw new PulsarAdminException(errMesg);
        }

        synchronized (schedulersLock) {
            // Associate this NS-name with the RG.
            this.namespaceToRGsMap.put(fqNamespaceName, rg);
            rgNamespaceRegisters.labels(resourceGroupName).inc();

            // Ensure schedulers are started if this is the first registration.
            maybeStartSchedulers();
        }
    }

    /**
     * UnRegisters a namespace from a resource group.
     *
     * @param resourceGroupName
     * @param fqNamespaceName   i.e., in "tenant/Namespace" format)
     * @throws if the RG does not exist, or if the NS does not references the RG yet.
     */
    public void unRegisterNameSpace(String resourceGroupName, NamespaceName fqNamespaceName)
            throws PulsarAdminException {
        ResourceGroup rg = checkResourceGroupExists(resourceGroupName);

        ResourceGroupOpStatus status = rg.registerUsage(fqNamespaceName.toString(), ResourceGroupRefTypes.Namespaces,
                false, this.resourceUsageTransportManagerMgr);
        if (status == ResourceGroupOpStatus.DoesNotExist) {
            String errMesg = String.format("Namespace %s does not yet reference resource group %s",
                    fqNamespaceName, resourceGroupName);
            throw new PulsarAdminException(errMesg);
        }

        aggregateLock.lock();

        Set<String> invalidateAllKeyForProduce = new HashSet<>();
        topicProduceStats.asMap().forEach((key, value) -> {
            TopicName topicName = TopicName.get(key);
            if (topicName.getNamespaceObject().equals(fqNamespaceName)) {
                invalidateAllKeyForProduce.add(key);
            }
        });
        topicProduceStats.invalidateAll(invalidateAllKeyForProduce);

        Set<String> invalidateAllKeyForReplication = new HashSet<>();
        topicToReplicatorsMap.forEach((key, value) -> {
            TopicName topicName = TopicName.get(key);
            if (topicName.getNamespaceObject().equals(fqNamespaceName)) {
                topicToReplicatorsMap.remove(key);
                value.forEach(n -> invalidateAllKeyForReplication.add(getReplicatorKey(topicName.toString(), n)));
            }
        });
        replicationDispatchStats.invalidateAll(invalidateAllKeyForReplication);

        Set<String> invalidateAllKeyForConsumer = new HashSet<>();
        topicConsumeStats.asMap().forEach((key, value) -> {
            TopicName topicName = TopicName.get(key);
            if (topicName.getNamespaceObject().equals(fqNamespaceName)) {
                invalidateAllKeyForConsumer.add(key);
            }
        });
        topicConsumeStats.invalidateAll(invalidateAllKeyForConsumer);

        aggregateLock.unlock();
        synchronized (schedulersLock) {
            // Dissociate this NS-name from the RG.
            this.namespaceToRGsMap.remove(fqNamespaceName, rg);
            rgNamespaceUnRegisters.labels(resourceGroupName).inc();

            // If this was the last registration (tenant or namespace), stop schedulers.
            maybeStopSchedulersIfIdle();
        }
    }

    /**
     * Registers a topic as a user of a resource group.
     *
     * @param resourceGroupName
     * @param topicName         complete topic name
     */
    public void registerTopic(String resourceGroupName, TopicName topicName) {
        ResourceGroup rg = resourceGroupsMap.get(resourceGroupName);
        if (rg == null) {
            throw new IllegalStateException("Resource group does not exist: " + resourceGroupName);
        }

        ResourceGroupOpStatus status = rg.registerUsage(topicName.toString(), ResourceGroupRefTypes.Topics,
                true, this.resourceUsageTransportManagerMgr);
        if (status == ResourceGroupOpStatus.Exists) {
            String msg = String.format("Topic %s already references the target resource group %s",
                    topicName, resourceGroupName);
            throw new IllegalStateException(msg);
        }

        synchronized (schedulersLock) {
            // Associate this topic-name with the RG.
            this.topicToRGsMap.put(topicName, rg);
            rgTopicRegisters.labels(resourceGroupName).inc();

            maybeStartSchedulers();
        }
    }

    /**
     * UnRegisters a topic from a resource group.
     *
     * @param topicName complete topic name
     */
    public void unRegisterTopic(TopicName topicName) {
        aggregateLock.lock();
        String topicNameString = topicName.toString();
        ResourceGroup remove = topicToRGsMap.remove(topicName);
        if (remove != null) {
            remove.registerUsage(topicNameString, ResourceGroupRefTypes.Topics,
                    false, this.resourceUsageTransportManagerMgr);
            rgTopicUnRegisters.labels(remove.resourceGroupName).inc();
        }
        topicProduceStats.invalidate(topicNameString);
        topicConsumeStats.invalidate(topicNameString);
        Set<String> replicators = topicToReplicatorsMap.remove(topicNameString);
        if (replicators != null) {
            List<String> keys = replicators.stream().map(n -> getReplicatorKey(topicNameString, n))
                    .collect(Collectors.toList());
            replicationDispatchStats.invalidateAll(keys);
        }
        aggregateLock.unlock();

        synchronized (schedulersLock) {
            maybeStopSchedulersIfIdle();
        }
    }

    /**
     * Return the resource group associated with a namespace.
     *
     * @param namespaceName
     * @throws if the RG does not exist, or if the NS already references the RG.
     */
    public ResourceGroup getNamespaceResourceGroup(NamespaceName namespaceName) {
        return this.namespaceToRGsMap.get(namespaceName);
    }

    @VisibleForTesting
    public ResourceGroup getTopicResourceGroup(TopicName topicName) {
        return this.topicToRGsMap.get(topicName);
    }

    @Override
    public void close() throws Exception {
        synchronized (schedulersLock) {
            if (aggregateLocalUsagePeriodicTask != null) {
                aggregateLocalUsagePeriodicTask.cancel(true);
                aggregateLocalUsagePeriodicTask = null;
            }
            if (calculateQuotaPeriodicTask != null) {
                calculateQuotaPeriodicTask.cancel(true);
                calculateQuotaPeriodicTask = null;
            }

            // Ensure the flag is consistent with the stopped state.
            schedulersRunning.set(false);
        }

        resourceGroupsMap.clear();
        tenantToRGsMap.clear();
        namespaceToRGsMap.clear();
        topicProduceStats.invalidateAll();
        topicConsumeStats.invalidateAll();
        replicationDispatchStats.invalidateAll();
    }

    private void incrementUsage(ResourceGroup resourceGroup,
                                ResourceGroupMonitoringClass monClass, BytesAndMessagesCount incStats,
                                String remoteCluster)
            throws PulsarAdminException {
        resourceGroup.incrementLocalUsageStats(monClass, incStats, remoteCluster);
        rgLocalUsageBytes.labels(resourceGroup.resourceGroupName, monClass.name(),
                        pulsar.getConfiguration().getClusterName(), remoteCluster != null ? remoteCluster : "")
                .inc(incStats.bytes);
        rgLocalUsageMessages.labels(resourceGroup.resourceGroupName, monClass.name(),
                        pulsar.getConfiguration().getClusterName(), remoteCluster != null ? remoteCluster : "")
                .inc(incStats.messages);
    }

    /**
     * Increments usage stats for the resource groups associated with the given namespace, tenant, and topic.
     * Expected to be called when a message is produced or consumed on a topic, or when we calculate
     * usage periodically in the background by going through broker-service stats. [Not yet decided
     * which model we will follow.] Broker-service stats will be cumulative, while calls from the
     * topic produce/consume code will be per-produce/consume.
     *
     * If the tenant and NS are associated with different RGs, the statistics on both RGs are updated.
     * If the tenant and NS are associated with the same RG, the stats on the RG are updated only once
     * If the tenant, NS and topic are associated with the same RG, the stats on the RG are updated only once
     * (to avoid a direct double-counting).
     * ToDo: will this distinction result in "expected semantics", or shock from users?
     * For now, the only caller is internal to this class.
     *
     * @param tenantName
     * @param nsName     Complete namespace name
     * @param topicName  Complete topic name
     * @param monClass
     * @param incStats
     * @returns true if the stats were updated; false if nothing was updated.
     */
    protected boolean incrementUsage(String tenantName, String nsName, String topicName,
                                     ResourceGroupMonitoringClass monClass,
                                     BytesAndMessagesCount incStats, String remoteCluster) throws PulsarAdminException {
        final ResourceGroup nsRG = this.namespaceToRGsMap.get(NamespaceName.get(nsName));
        final ResourceGroup tenantRG = this.tenantToRGsMap.get(tenantName);
        final ResourceGroup topicRG = this.topicToRGsMap.get(TopicName.get(topicName));
        if (tenantRG == null && nsRG == null && topicRG == null) {
            return false;
        }

        // Expect stats to increase monotonically.
        if (incStats.bytes < 0 || incStats.messages < 0) {
            String errMesg = String.format("incrementUsage on tenant=%s, NS=%s: bytes (%s) or mesgs (%s) is negative",
                    tenantName, nsName, incStats.bytes, incStats.messages);
            throw new PulsarAdminException(errMesg);
        }

        if (tenantRG == nsRG && nsRG == topicRG) {
            // Update only once in this case.
            // Note that we will update both tenant, namespace and topic RGs in other cases.
            incrementUsage(tenantRG, monClass, incStats, remoteCluster);
            return true;
        }

        if (tenantRG != null && tenantRG == nsRG) {
            // Tenant and Namespace GRs are same.
            incrementUsage(tenantRG, monClass, incStats, remoteCluster);
            if (topicRG == null) {
                return true;
            }
        }

        if (nsRG != null && nsRG == topicRG) {
            // Namespace and Topic GRs are same.
            incrementUsage(nsRG, monClass, incStats, remoteCluster);
            return true;
        }

        if (tenantRG != null) {
            // Tenant GR is different from other resource GR.
            incrementUsage(tenantRG, monClass, incStats, remoteCluster);
        }

        if (nsRG != null) {
            // Namespace GR is different from other resource GR.
            incrementUsage(nsRG, monClass, incStats, remoteCluster);
        }

        if (topicRG != null) {
            // Topic GR is different from other resource GR.
            incrementUsage(topicRG, monClass, incStats, remoteCluster);
        }

        return true;
    }

    // Visibility for testing.
    protected Map<String, BytesAndMessagesCount> getRGUsage(String rgName, ResourceGroupMonitoringClass monClass,
                                                            ResourceGroupUsageStatsType statsType)
            throws PulsarAdminException {
        final ResourceGroup rg = this.getResourceGroupInternal(rgName);
        if (rg != null) {
            switch (statsType) {
                case Cumulative:
                    return rg.getLocalUsageStatsCumulative(monClass);
                default:
                    String errStr = "Unsupported statsType: " + statsType;
                    throw new PulsarAdminException(errStr);
            }
        }
        return Collections.emptyMap();
    }

    /**
     * Get the RG with the given name. For internal operations only.
     */
    @VisibleForTesting
    ResourceGroup getResourceGroupInternal(String resourceGroupName) {
        if (resourceGroupName == null) {
            throw new IllegalArgumentException("Invalid null resource group name: " + resourceGroupName);
        }

        return resourceGroupsMap.get(resourceGroupName);
    }

    private ResourceGroup checkResourceGroupExists(String rgName) throws PulsarAdminException {
        ResourceGroup rg = this.getResourceGroupInternal(rgName);
        if (rg == null) {
            throw new PulsarAdminException("Resource group does not exist: " + rgName);
        }
        return rg;
    }

    private String getReplicatorKey(String topic, String replicationRemoteCluster) {
        return topic + replicationRemoteCluster;
    }

    // Find the difference between the last time stats were updated for this topic, and the current
    // time. If the difference is positive, update the stats.
    @VisibleForTesting
    protected void updateStatsWithDiff(String topicName, String replicationRemoteCluster, String tenantString,
                                       String nsString, long accByteCount, long accMsgCount,
                                       ResourceGroupMonitoringClass monClass) {
        Cache<String, BytesAndMessagesCount> hm;
        switch (monClass) {
            default:
                log.error("updateStatsWithDiff: Unknown monitoring class={}; ignoring", monClass);
                return;

            case Publish:
                hm = this.topicProduceStats;
                break;

            case Dispatch:
                hm = this.topicConsumeStats;
                break;

            case ReplicationDispatch:
                hm = this.replicationDispatchStats;
                break;
        }

        BytesAndMessagesCount bmDiff = new BytesAndMessagesCount();
        BytesAndMessagesCount bmOldCount;
        BytesAndMessagesCount bmNewCount = new BytesAndMessagesCount();

        bmNewCount.bytes = accByteCount;
        bmNewCount.messages = accMsgCount;

        String key;
        if (monClass == ResourceGroupMonitoringClass.ReplicationDispatch) {
            key = getReplicatorKey(topicName, replicationRemoteCluster);
            topicToReplicatorsMap.compute(topicName, (n, value) -> {
                if (value == null) {
                    value = new CopyOnWriteArraySet<>();
                }
                value.add(replicationRemoteCluster);
                return value;
            });
        } else {
            key = topicName;
        }
        bmOldCount = hm.getIfPresent(key);
        if (bmOldCount == null) {
            bmDiff.bytes = bmNewCount.bytes;
            bmDiff.messages = bmNewCount.messages;
        } else {
            bmDiff.bytes = bmNewCount.bytes - bmOldCount.bytes;
            bmDiff.messages = bmNewCount.messages - bmOldCount.messages;
        }

        if (bmDiff.bytes <= 0 || bmDiff.messages <= 0) {
            return;
        }

        try {
            boolean statsUpdated =
                    this.incrementUsage(tenantString, nsString, topicName, monClass, bmDiff, replicationRemoteCluster);
            if (log.isDebugEnabled()) {
                log.debug("updateStatsWithDiff for topic={}: monclass={} statsUpdated={} for tenant={}, namespace={}; "
                                + "by {} bytes, {} mesgs",
                        topicName, monClass, statsUpdated, tenantString, nsString,
                        bmDiff.bytes, bmDiff.messages);
            }
            hm.put(key, bmNewCount);
        } catch (Throwable t) {
            log.error("updateStatsWithDiff: got ex={} while aggregating for {} side",
                    t.getMessage(), monClass);
        }
    }

    // Visibility for testing.
    protected BytesAndMessagesCount getPublishRateLimiters(String rgName) throws PulsarAdminException {
        ResourceGroup rg = this.getResourceGroupInternal(rgName);
        if (rg == null) {
            throw new PulsarAdminException("Resource group does not exist: " + rgName);
        }

        final BytesAndMessagesCount values = rg.getRgPublishRateLimiterValues();
        if (values == null) {
            // The group is being deleted concurrently.
            throw new PulsarAdminException("Resource group does not exist: " + rgName);
        }
        return values;
    }

    // Visibility for testing.
    @VisibleForTesting
    protected static long getRgQuotaByteCount(String rgName, String monClassName, String localCluster,
                                                String remoteCluster) {
        return  (long) rgCalculatedQuotaBytes.labels(rgName, monClassName, localCluster,
                remoteCluster != null ? remoteCluster : "").get();
    }

    // Visibility for testing.
    @VisibleForTesting
    protected static long getRgQuotaByte(String rgName, String monClassName, String localCluster,
                                           String remoteCluster) {
        return  (long) rgCalculatedQuotaBytesGauge.labels(rgName, monClassName, localCluster,
                remoteCluster != null ? remoteCluster : "").get();
    }

    // Visibility for testing.
    @VisibleForTesting
    protected static long getRgQuotaMessageCount(String rgName, String monClassName, String localCluster,
                                                   String remoteCluster) {
        return (long) rgCalculatedQuotaMessages.labels(rgName, monClassName, localCluster,
                remoteCluster != null ? remoteCluster : "").get();
    }

    // Visibility for testing.
    @VisibleForTesting
    protected static double getRgQuotaMessage(String rgName, String monClassName, String localCluster,
                                              String remoteCluster) {
        return rgCalculatedQuotaMessagesGauge.labels(rgName, monClassName, localCluster,
                remoteCluster != null ? remoteCluster : "").get();
    }

    // Visibility for testing.
    @VisibleForTesting
    protected static long getRgLocalUsageByteCount(String rgName, String monClassName, String localCluster,
                                                     String remoteCluster) {
        return (long) rgLocalUsageBytes.labels(rgName, monClassName, localCluster,
                        remoteCluster != null ? remoteCluster : "").get();
    }

    // Visibility for testing.
    @VisibleForTesting
    protected static long getRgLocalUsageMessageCount(String rgName, String monClassName, String localCluster,
                                                        String remoteCluster) {
        return (long) rgLocalUsageMessages.labels(rgName, monClassName, localCluster,
                remoteCluster != null ? remoteCluster : "").get();
    }

    // Visibility for testing.
    protected static long getRgUpdatesCount (String rgName) {
        return (long) rgUpdates.labels(rgName).get();
    }

    // Visibility for testing.
    protected static long getRgTenantRegistersCount(String rgName) {
        return (long) rgTenantRegisters.labels(rgName).get();
    }

    // Visibility for testing.
    protected static long getRgTenantUnRegistersCount(String rgName) {
        return (long) rgTenantUnRegisters.labels(rgName).get();
    }

    // Visibility for testing.
    protected static long getRgNamespaceRegistersCount(String rgName) {
        return (long) rgNamespaceRegisters.labels(rgName).get();
    }

    // Visibility for testing.
    protected static long getRgNamespaceUnRegistersCount(String rgName) {
        return (long) rgNamespaceUnRegisters.labels(rgName).get();
    }

    // Visibility for testing.
    protected static Value getRgUsageAggregationLatency() {
        return rgUsageAggregationLatency.get();
    }

    // Visibility for testing.
    protected static Value getRgQuotaCalculationTime() {
        return rgQuotaCalculationLatency.get();
    }

    // Periodically aggregate the usage from all topics known to the BrokerService.
    // Visibility for unit testing.
    protected void aggregateResourceGroupLocalUsages() {
        final Timer aggrUsageTimer = rgUsageAggregationLatency.startTimer();
        BrokerService bs = this.pulsar.getBrokerService();
        Map<String, TopicStatsImpl> topicStatsMap = bs.getTopicStats();

        aggregateLock.lock();
        for (Entry<String, TopicStatsImpl> entry : topicStatsMap.entrySet()) {
            final String topicName = entry.getKey();
            final TopicStats topicStats = entry.getValue();
            final TopicName topic = TopicName.get(topicName);
            final String tenantString = topic.getTenant();
            final String nsString = topic.getNamespace();
            final NamespaceName fqNamespace = topic.getNamespaceObject();

            // Can't use containsKey here, as that checks for exact equality
            // (we need a check for string-comparison).
            val tenantRG = this.tenantToRGsMap.get(tenantString);
            val namespaceRG = this.namespaceToRGsMap.get(fqNamespace);
            val topicRG = this.topicToRGsMap.get(topic);
            if (tenantRG == null && namespaceRG == null && topicRG == null) {
                // This topic's NS/tenant are not registered to any RG.
                continue;
            }

            topicStats.getReplication().forEach((remoteCluster, stats) -> {
                this.updateStatsWithDiff(topicName, remoteCluster, tenantString, nsString,
                        stats.getBytesOutCount(),
                        stats.getMsgOutCount(),
                        ResourceGroupMonitoringClass.ReplicationDispatch
                );
            });
            this.updateStatsWithDiff(topicName, null, tenantString, nsString,
                    topicStats.getBytesInCounter(), topicStats.getMsgInCounter(),
                    ResourceGroupMonitoringClass.Publish);
            this.updateStatsWithDiff(topicName, null, tenantString, nsString,
                    topicStats.getBytesOutCounter(), topicStats.getMsgOutCounter(),
                    ResourceGroupMonitoringClass.Dispatch);
        }
        aggregateLock.unlock();
        double diffTimeSeconds = aggrUsageTimer.observeDuration();
        if (log.isDebugEnabled()) {
            log.debug("aggregateResourceGroupLocalUsages took {} milliseconds", diffTimeSeconds * 1000);
        }

        // Check any re-scheduling requirements for next time.
        // Use the same period as getResourceUsagePublishIntervalInSecs;
        // cancel and re-schedule this task if the period of execution has changed.
        synchronized (schedulersLock) {
            long newPeriodInSeconds = getPublishPeriodInSeconds(aggregateLocalUsagePeriodInSeconds);
            if (schedulersRunning.get() && newPeriodInSeconds != this.aggregateLocalUsagePeriodInSeconds) {
                if (this.aggregateLocalUsagePeriodicTask == null) {
                    log.error("aggregateResourceGroupLocalUsages: Unable to find running task to cancel when "
                                    + "publish period changed from {} to {} {}",
                            this.aggregateLocalUsagePeriodInSeconds, newPeriodInSeconds, timeUnitScale);
                } else {
                    boolean cancelStatus = this.aggregateLocalUsagePeriodicTask.cancel(true);
                    log.info("aggregateResourceGroupLocalUsages: Got status={} in cancel of periodic "
                                    + "when publish period changed from {} to {} {}",
                            cancelStatus, this.aggregateLocalUsagePeriodInSeconds, newPeriodInSeconds,
                            timeUnitScale);
                }
                this.aggregateLocalUsagePeriodicTask = pulsar.getExecutor().scheduleAtFixedRate(
                        catchingAndLoggingThrowables(this::runAggregateResourceGroupLocalUsages),
                        newPeriodInSeconds,
                        newPeriodInSeconds,
                        timeUnitScale);
                this.aggregateLocalUsagePeriodInSeconds = newPeriodInSeconds;
            }
        }
    }

    // How long a remote broker may stay silent before the usage it last reported is dropped. A running broker can
    // legitimately skip up to MaxUsageReportSuppressRounds reports, when its usage barely changes.
    private long getRemoteBrokerUsageExpiryMillis() {
        return TimeUnit.SECONDS.toMillis(getPublishPeriodInSeconds(resourceUsagePublishPeriodInSeconds))
                * (pulsar.getConfiguration().getResourceUsageMaxUsageReportSuppressRounds() + 1
                + RemoteBrokerUsageExpiryExtraRounds);
    }

    // Periodically calculate the updated quota for all RGs in the background,
    // from the reports received from other brokers.
    // [Visibility for unit testing.]
    protected void calculateQuotaForAllResourceGroups() {
        if (resourceGroupsMap.isEmpty()) {
            return;
        }
        // Calculate the quota for the next window for this RG, based on the observed usage.
        final Timer quotaCalcTimer = rgQuotaCalculationLatency.startTimer();
        this.resourceGroupsMap.forEach((rgName, resourceGroup) -> {
            for (ResourceGroupMonitoringClass monClass : ResourceGroupMonitoringClass.values()) {
                try {
                    calculateQuotaByMonClass(rgName, resourceGroup, monClass);
                } catch (Throwable t) {
                    log.error("Got exception={} while calculating new quota for monitoring-class={} of RG={}",
                            t.getMessage(), monClass, rgName);
                }
            }
        });
        double diffTimeSeconds = quotaCalcTimer.observeDuration();
        if (log.isDebugEnabled()) {
            log.debug("calculateQuotaForAllResourceGroups took {} milliseconds", diffTimeSeconds * 1000);
        }

        // Check any re-scheduling requirements for next time.
        // Use the same period as getResourceUsagePublishIntervalInSecs;
        // cancel and re-schedule this task if the period of execution has changed.
        synchronized (schedulersLock) {
            long newPeriodInSeconds = getPublishPeriodInSeconds(resourceUsagePublishPeriodInSeconds);
            if (schedulersRunning.get() && newPeriodInSeconds != this.resourceUsagePublishPeriodInSeconds) {
                if (this.calculateQuotaPeriodicTask == null) {
                    log.error("calculateQuotaForAllResourceGroups: Unable to find running task to cancel when "
                                    + "publish period changed from {} to {} {}",
                            this.resourceUsagePublishPeriodInSeconds, newPeriodInSeconds, timeUnitScale);
                } else {
                    boolean cancelStatus = this.calculateQuotaPeriodicTask.cancel(true);
                    log.info("calculateQuotaForAllResourceGroups: Got status={} in cancel of periodic "
                                    + " when publish period changed from {} to {} {}",
                            cancelStatus, this.resourceUsagePublishPeriodInSeconds, newPeriodInSeconds,
                            timeUnitScale);
                }
                this.calculateQuotaPeriodicTask = pulsar.getExecutor().scheduleAtFixedRate(
                        catchingAndLoggingThrowables(this::runCalculateQuotaForAllResourceGroups),
                        newPeriodInSeconds,
                        newPeriodInSeconds,
                        timeUnitScale);
                this.resourceUsagePublishPeriodInSeconds = newPeriodInSeconds;
            }
        }
    }

    private void runAggregateResourceGroupLocalUsages() {
        if (!shouldRunPeriodicTasks()) {
            return;
        }
        aggregateResourceGroupLocalUsages();
    }

    private void runCalculateQuotaForAllResourceGroups() {
        if (!shouldRunPeriodicTasks()) {
            return;
        }
        calculateQuotaForAllResourceGroups();
    }

    // Returns true if at least one tenant or namespace is registered to resource group.
    private boolean hasActiveResourceGroups() {
        return !tenantToRGsMap.isEmpty() || !namespaceToRGsMap.isEmpty() || !topicToRGsMap.isEmpty()
                || !topicToReplicatorsMap.isEmpty();
    }

    /**
     * Whether the periodic ResourceGroupService tasks (aggregation & quota calculation) should run.
     * True only when:
     *  1. the scheduler flag is set,
     *  2. at least one Resource Group exists locally, and
     *  3. at least one tenant or namespace is registered to Resource Group.
     */
    private boolean shouldRunPeriodicTasks() {
        return schedulersRunning.get()
                && !resourceGroupsMap.isEmpty()
                && hasActiveResourceGroups();
    }

    private long getPublishPeriodInSeconds(long currentPeriod) {
        // Dynamic overrides stored before validation was added can still be non-positive.
        long period = pulsar.getConfiguration().getResourceUsageTransportPublishIntervalInSecs();
        return period > 0 ? period : currentPeriod;
    }

    // Start periodic aggregation/quota schedulers if we actually need them.
    private void maybeStartSchedulers() {
        if (!hasActiveResourceGroups()) {
            return;
        }
        if (schedulersRunning.compareAndSet(false, true)) {
            final long periodInSecs = getPublishPeriodInSeconds(resourceUsagePublishPeriodInSeconds);
            this.aggregateLocalUsagePeriodInSeconds = this.resourceUsagePublishPeriodInSeconds = periodInSecs;
            this.aggregateLocalUsagePeriodicTask = pulsar.getExecutor().scheduleAtFixedRate(
                    catchingAndLoggingThrowables(this::runAggregateResourceGroupLocalUsages),
                    periodInSecs, periodInSecs, timeUnitScale);
            this.calculateQuotaPeriodicTask = pulsar.getExecutor().scheduleAtFixedRate(
                    catchingAndLoggingThrowables(this::runCalculateQuotaForAllResourceGroups),
                    periodInSecs, periodInSecs, timeUnitScale);
            if (log.isInfoEnabled()) {
                log.info("Started ResourceGroupService periodic tasks with period={} {}", periodInSecs, timeUnitScale);
            }
        }
    }

    @VisibleForTesting
    protected void calculateQuotaByMonClass(String rgName, ResourceGroup resourceGroup,
                                            ResourceGroupMonitoringClass monClass) throws PulsarAdminException {
        // Drop the usage of the remote brokers that stopped reporting before it is counted again.
        resourceGroup.removeStaleRemoteBrokerUsage(monClass, getRemoteBrokerUsageExpiryMillis());
        Map<String /* remoteCluster */, BytesAndMessagesCount> globalUsageStats =
                resourceGroup.getGlobalUsageStats(monClass);
        Map<String /* remoteCluster */, BytesAndMessagesCount> localUsageStats =
                resourceGroup.getLocalUsageStatsFromBrokerReports(monClass);
        Map<String /* remoteCluster */, BytesAndMessagesCount> confLimits =
                resourceGroup.getConfLimits(monClass);

        org.apache.pulsar.common.policies.data.ResourceGroup rgConfig = resourceGroup.getRgConfig();
        Set<String> specificClusters;
        if (monClass.equals(ResourceGroupMonitoringClass.ReplicationDispatch)) {
            Map<String, DispatchRate> replicatorDispatchRateMap = rgConfig.getReplicatorDispatchRate();
            specificClusters =
                    !replicatorDispatchRateMap.isEmpty() ? replicatorDispatchRateMap.keySet() : Collections.emptySet();
        } else {
            specificClusters = Collections.emptySet();
        }

        // Accumulate local and global usage for clusters that do NOT have specific per-cluster limits.
        long totalGlobalBytesLocal = 0;
        long totalGlobalMsgsLocal = 0;
        long totalGlobalBytes = 0;
        long totalGlobalMsgs = 0;
        Long globalByteLimit = null;
        Long globalMsgLimit = null;
        for (Entry<String, BytesAndMessagesCount> entry : localUsageStats.entrySet()) {
            String remoteCluster = entry.getKey();
            if (!specificClusters.contains(resourceGroup.getReplicatorDispatchRateLimiterKey(remoteCluster))) {
                BytesAndMessagesCount local = entry.getValue();
                totalGlobalBytesLocal += local.bytes;
                totalGlobalMsgsLocal += local.messages;
                BytesAndMessagesCount global = globalUsageStats.get(remoteCluster);
                if (global != null) {
                    totalGlobalBytes += global.bytes;
                    totalGlobalMsgs += global.messages;
                }
                // Get configured limits
                if (globalByteLimit == null && globalMsgLimit == null) {
                    BytesAndMessagesCount conf = confLimits.get(remoteCluster);
                    if (conf != null) {
                        globalByteLimit = conf.bytes;
                        globalMsgLimit = conf.messages;
                    }
                }
            }
        }

        // Compute global quota
        BytesAndMessagesCount globalQuota = new BytesAndMessagesCount();
        globalQuota.bytes = this.quotaCalculator.computeLocalQuota(globalByteLimit == null ? 0 : globalByteLimit,
                totalGlobalBytesLocal,
                new long[]{totalGlobalBytes});
        globalQuota.messages = this.quotaCalculator.computeLocalQuota(globalMsgLimit == null ? 0 : globalMsgLimit,
                totalGlobalMsgsLocal,
                new long[]{totalGlobalMsgs});
        for (Entry<String, BytesAndMessagesCount> localUsageEntry : localUsageStats.entrySet()) {
            String remoteCluster = localUsageEntry.getKey();
            BytesAndMessagesCount quota = null;
            if (monClass.equals(ResourceGroupMonitoringClass.ReplicationDispatch)) {
                if (!rgConfig.getReplicatorDispatchRate().isEmpty()) {
                    BytesAndMessagesCount localUsage = localUsageEntry.getValue();
                    BytesAndMessagesCount globalUsage =
                            globalUsageStats.getOrDefault(remoteCluster, new BytesAndMessagesCount());
                    if (specificClusters.contains(resourceGroup.getReplicatorDispatchRateLimiterKey(remoteCluster))) {
                        // Use specific config
                        BytesAndMessagesCount conf =
                                confLimits.getOrDefault(remoteCluster, new BytesAndMessagesCount());
                        quota = new BytesAndMessagesCount();
                        quota.bytes = this.quotaCalculator.computeLocalQuota(conf.bytes, localUsage.bytes,
                                new long[]{globalUsage.bytes});
                        quota.messages = this.quotaCalculator.computeLocalQuota(conf.messages, localUsage.messages,
                                new long[]{globalUsage.messages});
                        resourceGroup.updateLocalQuota(monClass, quota, remoteCluster);
                    }
                }
            }
            if (quota == null) {
                resourceGroup.updateLocalQuota(monClass, globalQuota, null); // null means default/global
            }
            String localCluster = pulsar.getConfiguration().getClusterName();
            incRgCalculatedQuota(rgName, monClass, quota == null ? globalQuota : quota,
                    resourceUsagePublishPeriodInSeconds, localCluster,
                    remoteCluster);
        }
    }

    private void initialize() {
        long resourceUsagePublishPeriodInMS =
                TimeUnit.SECONDS.toMillis(pulsar.getConfiguration().getResourceUsageTransportPublishIntervalInSecs());
        long statsCacheInMS = resourceUsagePublishPeriodInMS * 2;
        topicProduceStats = newStatsCache(statsCacheInMS);
        topicConsumeStats = newStatsCache(statsCacheInMS);
        replicationDispatchStats = newStatsCache(statsCacheInMS);

        synchronized (schedulersLock) {
            maybeStartSchedulers();
        }
    }

    // Stop schedulers when no tenant or namespace registrations remain.
        private void maybeStopSchedulersIfIdle () {
            if (hasActiveResourceGroups()) {
                return;
            }
            if (schedulersRunning.compareAndSet(true, false)) {
                if (aggregateLocalUsagePeriodicTask != null) {
                    aggregateLocalUsagePeriodicTask.cancel(true);
                    aggregateLocalUsagePeriodicTask = null;
                }
                if (calculateQuotaPeriodicTask != null) {
                    calculateQuotaPeriodicTask.cancel(true);
                    calculateQuotaPeriodicTask = null;
                }
                if (log.isInfoEnabled()) {
                    log.info("Stopped ResourceGroupService periodic tasks because no registrations remain");
                }
            }
        }

    private void checkRGCreateParams(String rgName, org.apache.pulsar.common.policies.data.ResourceGroup rgConfig)
            throws PulsarAdminException {
        if (rgConfig == null) {
            throw new IllegalArgumentException("ResourceGroupCreate: Invalid null ResourceGroup config");
        }

        if (rgName.isEmpty()) {
            throw new IllegalArgumentException("ResourceGroupCreate: can't create resource group with an empty name");
        }

        ResourceGroup rg = getResourceGroupInternal(rgName);
        if (rg != null) {
            throw new PulsarAdminException("Resource group already exists:" + rgName);
        }
    }

    static void incRgCalculatedQuota(String rgName, ResourceGroupMonitoringClass monClass,
                                     BytesAndMessagesCount updatedQuota, long resourceUsagePublishPeriodInSeconds,
                                     String localCluster, String remoteCluster) {
        // Guard against unconfigured quota settings, for which computeLocalQuota will return negative.
        if (updatedQuota.messages >= 0) {
            rgCalculatedQuotaMessages.labels(rgName, monClass.name(), localCluster,
                            remoteCluster != null ? remoteCluster : "")
                    .inc(updatedQuota.messages * resourceUsagePublishPeriodInSeconds);
            rgCalculatedQuotaMessagesGauge.labels(rgName, monClass.name(), localCluster,
                    remoteCluster != null ? remoteCluster : "").set(updatedQuota.messages);
        }
        if (updatedQuota.bytes >= 0) {
            rgCalculatedQuotaBytes.labels(rgName, monClass.name(), localCluster,
                            remoteCluster != null ? remoteCluster : "")
                    .inc(updatedQuota.bytes * resourceUsagePublishPeriodInSeconds);
            rgCalculatedQuotaBytesGauge.labels(rgName, monClass.name(), localCluster,
                    remoteCluster != null ? remoteCluster : "").set(updatedQuota.bytes);
        }
    }

    @VisibleForTesting
    protected Cache<String, BytesAndMessagesCount> newStatsCache(long durationMS) {
        return Caffeine.newBuilder()
                .expireAfterAccess(durationMS, TimeUnit.MILLISECONDS)
                .build();
    }

    private static final Logger log = LoggerFactory.getLogger(ResourceGroupService.class);

    @Getter
    private final PulsarService pulsar;

    protected final ResourceQuotaCalculator quotaCalculator;
    private ResourceUsageTransportManager resourceUsageTransportManagerMgr;

    // rgConfigListener is used only through its side effects in the ctors, to set up RG/NS loading in config-listeners.
    private final ResourceGroupConfigListener rgConfigListener;

    // Given a RG-name, get the resource-group
    private ConcurrentHashMap<String, ResourceGroup> resourceGroupsMap = new ConcurrentHashMap<>();

    // Given a tenant-name, record its associated resource-group
    private ConcurrentHashMap<String, ResourceGroup> tenantToRGsMap = new ConcurrentHashMap<>();

    // Given a qualified NS-name (i.e., in "tenant/namespace" format), record its associated resource-group
    private ConcurrentHashMap<NamespaceName, ResourceGroup> namespaceToRGsMap = new ConcurrentHashMap<>();
    private ConcurrentHashMap<TopicName, ResourceGroup> topicToRGsMap = new ConcurrentHashMap<>();
    private ConcurrentHashMap<String, Set<String>> topicToReplicatorsMap = new ConcurrentHashMap<>();
    private ReentrantLock aggregateLock = new ReentrantLock();

    // Maps to maintain the usage per topic, in produce/consume directions.
    private Cache<String, BytesAndMessagesCount> topicProduceStats;
    private Cache<String, BytesAndMessagesCount> topicConsumeStats;
    private Cache<String, BytesAndMessagesCount> replicationDispatchStats;

    // The task that periodically re-calculates the quota budget for local usage.
    private ScheduledFuture<?> aggregateLocalUsagePeriodicTask;
    private long aggregateLocalUsagePeriodInSeconds;

    // The task that periodically re-calculates the quota budget for local usage.
    private ScheduledFuture<?> calculateQuotaPeriodicTask;
    private long resourceUsagePublishPeriodInSeconds =
            ServiceConfiguration.DEFAULT_RESOURCE_USAGE_PUBLISH_INTERVAL_SECS;

    // Allow a pluggable scale on time units; for testing periodic functionality.
    private TimeUnit timeUnitScale;

    private final java.util.concurrent.atomic.AtomicBoolean schedulersRunning =
            new java.util.concurrent.atomic.AtomicBoolean(false);

    // Guards registration changes and the start, stop, and rescheduling of the periodic tasks.
    private final Object schedulersLock = new Object();

    // Convenient shorthand, for MaxUsageReportSuppressRounds converted to a time interval in milliseconds.
    protected static long maxIntervalForSuppressingReportsMSecs;

    // The number of publish rounds, on top of the longest silence of a running broker (MaxUsageReportSuppressRounds + 1
    // rounds), after which the usage reported by a remote broker is considered stale: it allows for the delay between
    // a broker publishing its usage and another broker receiving it.
    protected static final int RemoteBrokerUsageExpiryExtraRounds = 2;

    // Labels for the various counters used here.
    private static final String[] resourceGroupLabel = {"ResourceGroup"};
    private static final String[] resourceGroupMonitoringclassLabels =
            {"ResourceGroup", "MonitoringClass", "LocalCluster", "RemoteCluster"};

    private static final Counter rgCalculatedQuotaBytes = Counter.build()
            .name("pulsar_resource_group_calculated_bytes_quota")
            .help("Bytes quota calculated for resource group")
            .labelNames(resourceGroupMonitoringclassLabels)
            .register();
    private static final Gauge rgCalculatedQuotaBytesGauge = Gauge.build()
            .name("pulsar_resource_group_calculated_bytes_quota_gauge")
            .help("Bytes quota calculated for resource group")
            .labelNames(resourceGroupMonitoringclassLabels)
            .register();
    private static final Counter rgCalculatedQuotaMessages = Counter.build()
            .name("pulsar_resource_group_calculated_messages_quota")
            .help("Messages quota calculated for resource group")
            .labelNames(resourceGroupMonitoringclassLabels)
            .register();
    private static final Gauge rgCalculatedQuotaMessagesGauge = Gauge.build()
            .name("pulsar_resource_group_calculated_messages_quota_gauge")
            .help("Messages quota calculated for resource group")
            .labelNames(resourceGroupMonitoringclassLabels)
            .register();

    private static final Counter rgLocalUsageBytes = Counter.build()
            .name("pulsar_resource_group_bytes_used")
            .help("Bytes locally used within this resource group during the last aggregation interval")
            .labelNames(resourceGroupMonitoringclassLabels)
            .register();
    private static final Counter rgLocalUsageMessages = Counter.build()
            .name("pulsar_resource_group_messages_used")
            .help("Messages locally used within this resource group during the last aggregation interval")
            .labelNames(resourceGroupMonitoringclassLabels)
            .register();

    private static final Counter rgUpdates = Counter.build()
            .name("pulsar_resource_group_updates")
            .help("Number of update operations on the given resource group")
            .labelNames(resourceGroupLabel)
            .register();

    private static final Counter rgTenantRegisters = Counter.build()
            .name("pulsar_resource_group_tenant_registers")
            .help("Number of registrations of tenants")
            .labelNames(resourceGroupLabel)
            .register();
    private static final Counter rgTenantUnRegisters = Counter.build()
            .name("pulsar_resource_group_tenant_unregisters")
            .help("Number of un-registrations of tenants")
            .labelNames(resourceGroupLabel)
            .register();

    private static final Counter rgNamespaceRegisters = Counter.build()
            .name("pulsar_resource_group_namespace_registers")
            .help("Number of registrations of namespaces")
            .labelNames(resourceGroupLabel)
            .register();
    private static final Counter rgNamespaceUnRegisters = Counter.build()
            .name("pulsar_resource_group_namespace_unregisters")
            .help("Number of un-registrations of namespaces")
            .labelNames(resourceGroupLabel)
            .register();

    private static final Counter rgTopicRegisters = Counter.build()
            .name("pulsar_resource_group_topic_registers")
            .help("Number of registrations of topics")
            .labelNames(resourceGroupLabel)
            .register();
    private static final Counter rgTopicUnRegisters = Counter.build()
            .name("pulsar_resource_group_topic_unregisters")
            .help("Number of un-registrations of topics")
            .labelNames(resourceGroupLabel)
            .register();

    private static final Summary rgUsageAggregationLatency = Summary.build()
            .quantile(0.5, 0.05)
            .quantile(0.9, 0.01)
            .name("pulsar_resource_group_aggregate_usage_secs")
            .help("Time required to aggregate usage of all resource groups, in seconds.")
            .register();

    private static final Summary rgQuotaCalculationLatency = Summary.build()
            .quantile(0.5, 0.05)
            .quantile(0.9, 0.01)
            .name("pulsar_resource_group_calculate_quota_secs")
            .help("Time required to calculate quota of all resource groups, in seconds.")
            .register();

    @VisibleForTesting
    Cache<String, BytesAndMessagesCount> getTopicConsumeStats() {
        return this.topicConsumeStats;
    }

    @VisibleForTesting
    Cache<String, BytesAndMessagesCount> getTopicProduceStats() {
        return this.topicProduceStats;
    }

    @VisibleForTesting
    Cache<String, BytesAndMessagesCount> getReplicationDispatchStats() {
        return this.replicationDispatchStats;
    }

    @VisibleForTesting
    ConcurrentHashMap<String, Set<String>> getTopicToReplicatorsMap() {
        return this.topicToReplicatorsMap;
    }

    @VisibleForTesting
    ScheduledFuture<?> getAggregateLocalUsagePeriodicTask() {
        return this.aggregateLocalUsagePeriodicTask;
    }

    @VisibleForTesting
    ScheduledFuture<?> getCalculateQuotaPeriodicTask() {
        return this.calculateQuotaPeriodicTask;
    }

    @VisibleForTesting
    boolean isSchedulersRunning() {
        return schedulersRunning.get();
    }

    @VisibleForTesting
    void clearStats(){
        this.topicConsumeStats.invalidateAll();
        this.topicProduceStats.invalidateAll();
        this.replicationDispatchStats.invalidateAll();
    }
}
