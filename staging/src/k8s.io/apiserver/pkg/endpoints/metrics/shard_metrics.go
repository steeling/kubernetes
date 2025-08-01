/*
Copyright 2025 The Kubernetes Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package metrics

import (
	"context"
	"strconv"

	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apiserver/pkg/endpoints/request"
	compbasemetrics "k8s.io/component-base/metrics"
	"k8s.io/component-base/metrics/legacyregistry"
)

var (
	shardedListRequests = compbasemetrics.NewCounterVec(
		&compbasemetrics.CounterOpts{
			Name:           "apiserver_list_shard_requests_total",
			Help:           "Counter of LIST requests broken down by shard number, total shards, resource, and response type (success/error)",
			StabilityLevel: compbasemetrics.ALPHA,
		},
		[]string{"shard", "total_shards", "resource", "subresource", "namespace", "response_type"},
	)

	shardedWatchRequests = compbasemetrics.NewCounterVec(
		&compbasemetrics.CounterOpts{
			Name:           "apiserver_watch_shard_requests_total",
			Help:           "Counter of WATCH requests broken down by shard number, total shards, resource, and response type (success/error)",
			StabilityLevel: compbasemetrics.ALPHA,
		},
		[]string{"shard", "total_shards", "resource", "subresource", "namespace", "response_type"},
	)

	shardedListObjectsReturned = compbasemetrics.NewHistogramVec(
		&compbasemetrics.HistogramOpts{
			Name:           "apiserver_list_shard_objects_returned",
			Help:           "Number of objects returned per LIST request with sharding",
			Buckets:        []float64{0, 1, 10, 100, 1000, 10000},
			StabilityLevel: compbasemetrics.ALPHA,
		},
		[]string{"shard", "total_shards", "resource", "subresource", "namespace"},
	)
)

func init() {
	legacyregistry.MustRegister(shardedListRequests)
	legacyregistry.MustRegister(shardedWatchRequests)
	legacyregistry.MustRegister(shardedListObjectsReturned)
}

// RecordShardedListRequest records a LIST request with sharding parameters
func RecordShardedListRequest(ctx context.Context, shard, totalShards int32, responseType string) {
	if totalShards == 0 {
		// Not using sharding, don't record
		return
	}
	
	info, ok := request.RequestInfoFrom(ctx)
	if !ok {
		return
	}
	
	resource := "unknown"
	subresource := ""
	namespace := ""
	
	if info.Resource != "" {
		resource = info.Resource
	}
	if info.Subresource != "" {
		subresource = info.Subresource
	}
	if info.Namespace != "" {
		namespace = info.Namespace
	}
	
	shardedListRequests.WithLabelValues(
		strconv.Itoa(int(shard)),
		strconv.Itoa(int(totalShards)),
		resource,
		subresource,
		namespace,
		responseType,
	).Inc()
}

// RecordShardedWatchRequest records a WATCH request with sharding parameters
func RecordShardedWatchRequest(ctx context.Context, shard, totalShards int32, responseType string) {
	if totalShards == 0 {
		// Not using sharding, don't record
		return
	}
	
	info, ok := request.RequestInfoFrom(ctx)
	if !ok {
		return
	}
	
	resource := "unknown"
	subresource := ""
	namespace := ""
	
	if info.Resource != "" {
		resource = info.Resource
	}
	if info.Subresource != "" {
		subresource = info.Subresource
	}
	if info.Namespace != "" {
		namespace = info.Namespace
	}
	
	shardedWatchRequests.WithLabelValues(
		strconv.Itoa(int(shard)),
		strconv.Itoa(int(totalShards)),
		resource,
		subresource,
		namespace,
		responseType,
	).Inc()
}

// RecordShardedListObjectsReturned records the number of objects returned in a sharded LIST request
func RecordShardedListObjectsReturned(ctx context.Context, shard, totalShards int32, count int) {
	if totalShards == 0 {
		// Not using sharding, don't record
		return
	}
	
	info, ok := request.RequestInfoFrom(ctx)
	if !ok {
		return
	}
	
	resource := "unknown"
	subresource := ""
	namespace := ""
	
	if info.Resource != "" {
		resource = info.Resource
	}
	if info.Subresource != "" {
		subresource = info.Subresource
	}
	if info.Namespace != "" {
		namespace = info.Namespace
	}
	
	shardedListObjectsReturned.WithLabelValues(
		strconv.Itoa(int(shard)),
		strconv.Itoa(int(totalShards)),
		resource,
		subresource,
		namespace,
	).Observe(float64(count))
}

// ShardDistributionInfo provides information about shard distribution for a resource
type ShardDistributionInfo struct {
	Resource    schema.GroupVersionResource
	TotalShards int32
	ShardCounts map[int32]int64 // shard number -> object count
}