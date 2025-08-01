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

package apiserver

import (
	"context"
	"fmt"
	"testing"

	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/apiserver/pkg/storage"
	clientset "k8s.io/client-go/kubernetes"
	"k8s.io/kubernetes/test/integration/framework"
)

// TestListWithSharding tests that list operations with sharding work correctly
func TestListWithSharding(t *testing.T) {
	ctx := context.Background()

	_, config, closeFn := framework.StartTestServer(ctx, t, framework.TestServerSetup{})
	defer closeFn()

	clientset := clientset.NewForConfigOrDie(config)

	// Create test pods
	numPods := 100
	namespace := "test-sharding"

	// Create namespace
	_, err := clientset.CoreV1().Namespaces().Create(ctx, &v1.Namespace{
		ObjectMeta: metav1.ObjectMeta{Name: namespace},
	}, metav1.CreateOptions{})
	if err != nil {
		t.Fatalf("Failed to create namespace: %v", err)
	}

	// Create pods
	createdPods := make(map[string]*v1.Pod)
	for i := 0; i < numPods; i++ {
		pod := &v1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      fmt.Sprintf("test-pod-%d", i),
				Namespace: namespace,
			},
			Spec: v1.PodSpec{
				Containers: []v1.Container{
					{
						Name:  "test",
						Image: "busybox",
					},
				},
			},
		}
		created, err := clientset.CoreV1().Pods(namespace).Create(ctx, pod, metav1.CreateOptions{})
		if err != nil {
			t.Fatalf("Failed to create pod: %v", err)
		}
		createdPods[created.Name] = created
	}

	// Test different shard configurations
	testCases := []struct {
		name        string
		totalShards int32
		expectAll   bool
	}{
		{
			name:        "no sharding",
			totalShards: 0,
			expectAll:   true,
		},
		{
			name:        "2 shards",
			totalShards: 2,
			expectAll:   false,
		},
		{
			name:        "5 shards",
			totalShards: 5,
			expectAll:   false,
		},
		{
			name:        "10 shards",
			totalShards: 10,
			expectAll:   false,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			allFoundPods := sets.NewString()

			if tc.expectAll {
				// When totalShards is 0, we should get all pods
				list, err := clientset.CoreV1().Pods(namespace).List(ctx, metav1.ListOptions{
					TotalShards: tc.totalShards,
				})
				if err != nil {
					t.Fatalf("Failed to list pods: %v", err)
				}

				if len(list.Items) != numPods {
					t.Errorf("Expected %d pods, got %d", numPods, len(list.Items))
				}
			} else {
				// When using sharding, collect pods from all shards
				for shard := int32(0); shard < tc.totalShards; shard++ {
					list, err := clientset.CoreV1().Pods(namespace).List(ctx, metav1.ListOptions{
						Shard:       shard,
						TotalShards: tc.totalShards,
					})
					if err != nil {
						t.Fatalf("Failed to list pods for shard %d: %v", shard, err)
					}

					// Verify no duplicates across shards
					for _, pod := range list.Items {
						if allFoundPods.Has(pod.Name) {
							t.Errorf("Pod %s found in multiple shards", pod.Name)
						}
						allFoundPods.Insert(pod.Name)

						// Verify the pod should indeed be in this shard
						if !storage.ShouldSend(&pod, shard, tc.totalShards) {
							t.Errorf("Pod %s should not be in shard %d", pod.Name, shard)
						}
					}
				}

				// Verify all pods were found
				if allFoundPods.Len() != numPods {
					t.Errorf("Expected to find %d pods across all shards, found %d", numPods, allFoundPods.Len())
				}
			}
		})
	}
}

// TestWatchWithSharding tests that watch operations with sharding work correctly
func TestWatchWithSharding(t *testing.T) {
	ctx := context.Background()

	_, config, closeFn := framework.StartTestServer(ctx, t, framework.TestServerSetup{})
	defer closeFn()

	clientset := clientset.NewForConfigOrDie(config)

	namespace := "test-watch-sharding"

	// Create namespace
	_, err := clientset.CoreV1().Namespaces().Create(ctx, &v1.Namespace{
		ObjectMeta: metav1.ObjectMeta{Name: namespace},
	}, metav1.CreateOptions{})
	if err != nil {
		t.Fatalf("Failed to create namespace: %v", err)
	}

	totalShards := int32(3)

	// Start watches for each shard
	watchers := make([]<-chan watch.Event, totalShards)
	for shard := int32(0); shard < totalShards; shard++ {
		watcher, err := clientset.CoreV1().Pods(namespace).Watch(ctx, metav1.ListOptions{
			Shard:       shard,
			TotalShards: totalShards,
		})
		if err != nil {
			t.Fatalf("Failed to start watch for shard %d: %v", shard, err)
		}
		defer watcher.Stop()
		watchers[shard] = watcher.ResultChan()
	}

	// Create pods and verify they appear in the correct shard's watch
	numPods := 30
	for i := 0; i < numPods; i++ {
		pod := &v1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      fmt.Sprintf("watch-test-pod-%d", i),
				Namespace: namespace,
			},
			Spec: v1.PodSpec{
				Containers: []v1.Container{
					{
						Name:  "test",
						Image: "busybox",
					},
				},
			},
		}

		created, err := clientset.CoreV1().Pods(namespace).Create(ctx, pod, metav1.CreateOptions{})
		if err != nil {
			t.Fatalf("Failed to create pod: %v", err)
		}

		// Determine which shard this pod should appear in
		expectedShard := int32(-1)
		for shard := int32(0); shard < totalShards; shard++ {
			if storage.ShouldSend(created, shard, totalShards) {
				expectedShard = shard
				break
			}
		}

		if expectedShard == -1 {
			t.Fatalf("Pod %s not assigned to any shard", created.Name)
		}

		// Verify the pod appears in the correct shard's watch
		foundInShard := int32(-1)
		for shard := int32(0); shard < totalShards; shard++ {
			select {
			case event := <-watchers[shard]:
				if event.Type == watch.Added {
					pod := event.Object.(*v1.Pod)
					if pod.Name == created.Name {
						foundInShard = shard
					}
				}
			default:
				// No event in this shard
			}
		}

		if foundInShard != expectedShard {
			t.Errorf("Pod %s expected in shard %d but found in shard %d", created.Name, expectedShard, foundInShard)
		}
	}
}
