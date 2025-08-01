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

package storage

import (
	"hash/fnv"

	"github.com/lithammer/go-jump-consistent-hash"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// ShouldSend determines if an object should be sent based on sharding configuration.
// It uses consistent hashing on the object's UID to determine which shard the object belongs to.
// Returns true if:
// - totalShards is 0 (sharding disabled)
// - the object hashes to the specified shard
func ShouldSend(o metav1.Object, shard, totalShards int32) bool {
	if totalShards == 0 {
		return true
	}

	// Get the object's UID
	uid := string(o.GetUID())
	if uid == "" {
		// If no UID, use name+namespace as fallback for consistent hashing
		// This ensures the same logical object always goes to the same shard
		uid = o.GetNamespace() + "/" + o.GetName()
	}

	// Hash the UID using FNV-1a
	h := fnv.New64a()
	h.Write([]byte(uid))
	hash := h.Sum64()

	// Use jump consistent hash to determine which shard this object belongs to
	assignedShard := jump.Hash(hash, totalShards)

	return assignedShard == shard
}
