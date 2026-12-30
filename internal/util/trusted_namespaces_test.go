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
	"os"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	testOperatorNS = "ceph-volsync"
	testAppNS      = "app-1"
)

func TestNewTrustedNamespaces(t *testing.T) {
	tests := []struct {
		name       string
		operatorNS string
		list       string
		want       []string
		wantErr    bool
	}{
		{name: "empty list trusts only the operator namespace", operatorNS: testOperatorNS, want: []string{testOperatorNS}},
		{name: "no operator namespace and empty list trusts nothing", want: []string{}},
		{name: "list is trimmed, deduplicated and sorted", operatorNS: testOperatorNS,
			list: " app-2 ,app-1,,app-2, ", want: []string{testAppNS, "app-2", testOperatorNS}},
		{name: "invalid namespace is rejected", operatorNS: testOperatorNS, list: "app-1,Bad_NS", wantErr: true},
		{name: "wildcard is rejected", list: "*", wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tn, err := NewTrustedNamespaces(tt.operatorNS, tt.list)
			if tt.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.want, tn.List())
		})
	}
}

func TestTrustedNamespacesFromEnv(t *testing.T) {
	t.Run("unset trusts all namespaces", func(t *testing.T) {
		t.Setenv(TrustedNamespacesEnv, "")
		require.NoError(t, os.Unsetenv(TrustedNamespacesEnv))

		tn, err := TrustedNamespacesFromEnv(testOperatorNS)
		require.NoError(t, err)
		assert.True(t, tn.TrustAll())
		assert.True(t, tn.Contains(testOperatorNS))
		assert.True(t, tn.Contains("any-ns"))
		assert.Empty(t, tn.UntrustedReason("any-ns"))
		assert.Nil(t, tn.List())
	})

	t.Run("empty string trusts only operator namespace", func(t *testing.T) {
		t.Setenv(TrustedNamespacesEnv, "")

		tn, err := TrustedNamespacesFromEnv(testOperatorNS)
		require.NoError(t, err)
		assert.False(t, tn.TrustAll())
		assert.True(t, tn.Contains(testOperatorNS))
		assert.False(t, tn.Contains(testAppNS))
		assert.NotEmpty(t, tn.UntrustedReason(testAppNS))
		assert.Equal(t, []string{testOperatorNS}, tn.List())
	})

	t.Run("explicit list trusts operator and listed namespaces", func(t *testing.T) {
		t.Setenv(TrustedNamespacesEnv, testAppNS)

		tn, err := TrustedNamespacesFromEnv(testOperatorNS)
		require.NoError(t, err)
		assert.False(t, tn.TrustAll())
		assert.Equal(t, []string{testAppNS, testOperatorNS}, tn.List())
	})
}

func TestUntrustedReason(t *testing.T) {
	tn, err := NewTrustedNamespaces(testOperatorNS, testAppNS)
	require.NoError(t, err)

	assert.Empty(t, tn.UntrustedReason(testOperatorNS))
	assert.Empty(t, tn.UntrustedReason(testAppNS))
	reason := tn.UntrustedReason("team-a")
	assert.Contains(t, reason, `"team-a"`)
	assert.Contains(t, reason, TrustedNamespacesEnv)

	var nilTN *TrustedNamespaces
	assert.False(t, nilTN.Contains(testAppNS))
	assert.NotEmpty(t, nilTN.UntrustedReason(testAppNS))
	assert.Nil(t, nilTN.List())
}
