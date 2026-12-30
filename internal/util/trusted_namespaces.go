/*
Copyright 2026.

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

package util

import (
	"fmt"
	"os"
	"sort"
	"strings"

	"k8s.io/apimachinery/pkg/util/validation"
)

// TrustedNamespacesEnv lists the namespaces, in addition to the operator
// namespace, whose ReplicationSource/Destination objects are served.
const TrustedNamespacesEnv = "CEPH_VOLSYNC_TRUSTED_NAMESPACES"

// TrustedNamespaces is the set of namespaces whose ReplicationSource and
// ReplicationDestination objects the operator is allowed to serve.
type TrustedNamespaces struct {
	trustAll bool
	set      map[string]struct{}
}

// TrustedNamespacesFromEnv builds the trusted set from the
// CEPH_VOLSYNC_TRUSTED_NAMESPACES environment variable.
//   - If the variable is not set, all namespaces are trusted.
//   - If it is set to an empty string, no additional namespaces are trusted
//     (only operatorNS).
//   - Otherwise, operatorNS and each listed namespace are trusted.
func TrustedNamespacesFromEnv(operatorNS string) (*TrustedNamespaces, error) {
	val, ok := os.LookupEnv(TrustedNamespacesEnv)
	if !ok {
		return &TrustedNamespaces{trustAll: true}, nil
	}
	return NewTrustedNamespaces(operatorNS, val)
}

// NewTrustedNamespaces builds the trusted set from operatorNS and a comma
// separated list of namespaces. Empty entries are ignored; invalid names are
// rejected.
func NewTrustedNamespaces(operatorNS, list string) (*TrustedNamespaces, error) {
	tn := &TrustedNamespaces{set: map[string]struct{}{}}
	if operatorNS != "" {
		tn.set[operatorNS] = struct{}{}
	}
	for _, ns := range strings.Split(list, ",") {
		ns = strings.TrimSpace(ns)
		if ns == "" {
			continue
		}
		if errs := validation.IsDNS1123Label(ns); len(errs) > 0 {
			return nil, fmt.Errorf("invalid namespace %q in %s: %s",
				ns, TrustedNamespacesEnv, strings.Join(errs, "; "))
		}
		tn.set[ns] = struct{}{}
	}
	return tn, nil
}

// TrustAll reports whether all namespaces are trusted (env var unset).
func (tn *TrustedNamespaces) TrustAll() bool {
	return tn != nil && tn.trustAll
}

// Contains reports whether ns is trusted. A nil receiver trusts nothing.
func (tn *TrustedNamespaces) Contains(ns string) bool {
	if tn == nil {
		return false
	}
	if tn.trustAll {
		return true
	}
	_, ok := tn.set[ns]
	return ok
}

// List returns the trusted namespaces in sorted order, or nil when receiver
// is nil or all namespaces are trusted.
func (tn *TrustedNamespaces) List() []string {
	if tn == nil || tn.trustAll {
		return nil
	}
	out := make([]string, 0, len(tn.set))
	for ns := range tn.set {
		out = append(out, ns)
	}
	sort.Strings(out)
	return out
}

// UntrustedReason returns why objects in ns must not be served, or "" when
// ns is trusted.
func (tn *TrustedNamespaces) UntrustedReason(ns string) string {
	if tn.Contains(ns) {
		return ""
	}
	return fmt.Sprintf(
		"namespace %q is not trusted by the ceph-volsync-plugin operator: add it to the %s environment variable",
		ns, TrustedNamespacesEnv)
}
