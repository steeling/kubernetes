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

package validation

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/validation/field"
)

// ValidateListOptions validates the ListOptions fields.
func ValidateListOptions(options *metav1.ListOptions, fldPath *field.Path) field.ErrorList {
	allErrs := field.ErrorList{}

	// Validate shard fields
	if options.TotalShards < 0 {
		allErrs = append(allErrs, field.Invalid(fldPath.Child("totalShards"), options.TotalShards, "must be non-negative"))
	}

	if options.Shard < 0 {
		allErrs = append(allErrs, field.Invalid(fldPath.Child("shard"), options.Shard, "must be non-negative"))
	}

	// If TotalShards is set, validate that Shard is within range
	if options.TotalShards > 0 && options.Shard >= options.TotalShards {
		allErrs = append(allErrs, field.Invalid(fldPath.Child("shard"), options.Shard, "must be less than totalShards"))
	}

	// If Shard is set but TotalShards is 0, that's invalid
	if options.Shard > 0 && options.TotalShards == 0 {
		allErrs = append(allErrs, field.Invalid(fldPath.Child("shard"), options.Shard, "cannot be set when totalShards is 0"))
	}

	return allErrs
}