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
	"fmt"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
)

type testObject struct {
	metav1.TypeMeta
	metav1.ObjectMeta
}

func TestShouldSend(t *testing.T) {
	tests := []struct {
		name        string
		obj         metav1.Object
		shard       int32
		totalShards int32
		want        bool
	}{
		{
			name: "totalShards is 0, always return true",
			obj: &testObject{
				ObjectMeta: metav1.ObjectMeta{
					Name: "test",
					UID:  "12345",
				},
			},
			shard:       0,
			totalShards: 0,
			want:        true,
		},
		{
			name: "totalShards is 0, shard doesn't matter",
			obj: &testObject{
				ObjectMeta: metav1.ObjectMeta{
					Name: "test",
					UID:  "12345",
				},
			},
			shard:       5,
			totalShards: 0,
			want:        true,
		},
		{
			name: "single shard always gets everything",
			obj: &testObject{
				ObjectMeta: metav1.ObjectMeta{
					Name: "test",
					UID:  "12345",
				},
			},
			shard:       0,
			totalShards: 1,
			want:        true,
		},
		{
			name: "object without UID uses name/namespace",
			obj: &testObject{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test",
					Namespace: "default",
				},
			},
			shard:       1, // This specific combination actually hashes to shard 1
			totalShards: 2,
			want:        true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := ShouldSend(tt.obj, tt.shard, tt.totalShards)
			if got != tt.want {
				t.Errorf("ShouldSend() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestShouldSendDistribution(t *testing.T) {
	// Test that objects are distributed across shards
	totalShards := int32(5)
	numObjects := 1000
	
	shardCounts := make(map[int32]int)
	for i := int32(0); i < totalShards; i++ {
		shardCounts[i] = 0
	}
	
	// Create objects with different UIDs
	for i := 0; i < numObjects; i++ {
		obj := &testObject{
			ObjectMeta: metav1.ObjectMeta{
				Name: fmt.Sprintf("test-%d", i),
				UID:  types.UID(fmt.Sprintf("uid-%d", i)),
			},
		}
		
		// Find which shard this object belongs to
		for shard := int32(0); shard < totalShards; shard++ {
			if ShouldSend(obj, shard, totalShards) {
				shardCounts[shard]++
				break
			}
		}
	}
	
	// Verify all objects were assigned to exactly one shard
	total := 0
	for shard, count := range shardCounts {
		total += count
		t.Logf("Shard %d: %d objects (%.1f%%)", shard, count, float64(count)/float64(numObjects)*100)
		
		// Each shard should get roughly 1/totalShards of the objects
		// Allow 20% deviation
		expectedCount := numObjects / int(totalShards)
		minCount := int(float64(expectedCount) * 0.8)
		maxCount := int(float64(expectedCount) * 1.2)
		
		if count < minCount || count > maxCount {
			t.Errorf("Shard %d has %d objects, expected between %d and %d", shard, count, minCount, maxCount)
		}
	}
	
	if total != numObjects {
		t.Errorf("Total objects across all shards: %d, expected %d", total, numObjects)
	}
}

func TestShouldSendConsistency(t *testing.T) {
	// Test that the same object always goes to the same shard
	obj := &testObject{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "consistent-test",
			Namespace: "default",
			UID:       "consistent-uid-12345",
		},
	}
	
	totalShards := int32(10)
	
	// Find which shard this object belongs to
	assignedShard := int32(-1)
	for shard := int32(0); shard < totalShards; shard++ {
		if ShouldSend(obj, shard, totalShards) {
			assignedShard = shard
			break
		}
	}
	
	if assignedShard == -1 {
		t.Fatal("Object was not assigned to any shard")
	}
	
	// Call multiple times and verify it always goes to the same shard
	for i := 0; i < 100; i++ {
		for shard := int32(0); shard < totalShards; shard++ {
			shouldSend := ShouldSend(obj, shard, totalShards)
			if shard == assignedShard && !shouldSend {
				t.Errorf("Iteration %d: Object should be sent to shard %d but wasn't", i, shard)
			} else if shard != assignedShard && shouldSend {
				t.Errorf("Iteration %d: Object should not be sent to shard %d but was", i, shard)
			}
		}
	}
}

func TestShouldSendNoOverlap(t *testing.T) {
	// Test that each object is assigned to exactly one shard
	totalShards := int32(7)
	
	for i := 0; i < 100; i++ {
		obj := &testObject{
			ObjectMeta: metav1.ObjectMeta{
				Name: fmt.Sprintf("no-overlap-test-%d", i),
				UID:  types.UID(fmt.Sprintf("no-overlap-uid-%d", i)),
			},
		}
		
		assignedShards := sets.NewInt32()
		for shard := int32(0); shard < totalShards; shard++ {
			if ShouldSend(obj, shard, totalShards) {
				assignedShards.Insert(shard)
			}
		}
		
		if assignedShards.Len() != 1 {
			t.Errorf("Object %s assigned to %d shards, expected exactly 1: %v", obj.GetName(), assignedShards.Len(), assignedShards.List())
		}
	}
}