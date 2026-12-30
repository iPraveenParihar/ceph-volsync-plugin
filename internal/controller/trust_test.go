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

package controller

import (
	"context"
	"testing"

	volsyncv1alpha1 "github.com/backube/volsync/api/v1alpha1"
	"github.com/backube/volsync/controllers/mover"
	"github.com/go-logr/logr"
	snapv1 "github.com/kubernetes-csi/external-snapshotter/client/v8/apis/volumesnapshot/v1"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/tools/events"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	cephpluginmover "github.com/RamenDR/ceph-volsync-plugin/internal/mover"
	"github.com/RamenDR/ceph-volsync-plugin/internal/util"
)

const (
	operatorNS          = "ceph-volsync"
	trustedNS           = "app-1"
	untrustedNS         = "team-a"
	cephRBD             = "openshift-storage.rbd.csi.ceph.com"
	unrelatedSecretName = "app-secret"
)

// recordingBuilder records the privileged flag it was called with and never
// builds a mover, so reconciliation stops right after the trust gate.
type recordingBuilder struct {
	calls      int
	privileged []bool
}

func (b *recordingBuilder) FromSource(_ client.Client, _ logr.Logger, _ events.EventRecorder,
	_ *volsyncv1alpha1.ReplicationSource, privileged bool) (mover.Mover, error) {
	b.calls++
	b.privileged = append(b.privileged, privileged)
	return nil, nil
}

func (b *recordingBuilder) FromDestination(_ client.Client, _ logr.Logger, _ events.EventRecorder,
	_ *volsyncv1alpha1.ReplicationDestination, privileged bool) (mover.Mover, error) {
	b.calls++
	b.privileged = append(b.privileged, privileged)
	return nil, nil
}

func (b *recordingBuilder) Name() string        { return "recording" }
func (b *recordingBuilder) VersionInfo() string { return "" }

func withRecordingBuilder(t *testing.T) *recordingBuilder {
	t.Helper()
	b := &recordingBuilder{}
	saved := cephpluginmover.Catalog
	cephpluginmover.Catalog = []cephpluginmover.Builder{b}
	t.Cleanup(func() { cephpluginmover.Catalog = saved })
	return b
}

func newTestScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	s := runtime.NewScheme()
	require.NoError(t, clientgoscheme.AddToScheme(s))
	require.NoError(t, volsyncv1alpha1.AddToScheme(s))
	require.NoError(t, snapv1.AddToScheme(s))
	return s
}

func newTestClient(t *testing.T, objs ...client.Object) client.Client {
	t.Helper()
	s := newTestScheme(t)
	return fake.NewClientBuilder().WithScheme(s).WithObjects(objs...).
		WithStatusSubresource(&volsyncv1alpha1.ReplicationSource{},
			&volsyncv1alpha1.ReplicationDestination{}).
		Build()
}

func testTrusted(t *testing.T) *util.TrustedNamespaces {
	t.Helper()
	tn, err := util.NewTrustedNamespaces(operatorNS, trustedNS)
	require.NoError(t, err)
	return tn
}

func newRS(ns, provider string) *volsyncv1alpha1.ReplicationSource {
	return &volsyncv1alpha1.ReplicationSource{
		ObjectMeta: metav1.ObjectMeta{Name: testRSName, Namespace: ns, UID: types.UID("rs-uid")},
		Spec: volsyncv1alpha1.ReplicationSourceSpec{
			SourcePVC: "data",
			External: &volsyncv1alpha1.ReplicationSourceExternalSpec{
				Provider:   provider,
				Parameters: map[string]string{"copyMethod": "Snapshot"},
			},
		},
	}
}

func newRD(ns, provider string) *volsyncv1alpha1.ReplicationDestination {
	return &volsyncv1alpha1.ReplicationDestination{
		ObjectMeta: metav1.ObjectMeta{Name: "test-rd", Namespace: ns, UID: types.UID("rd-uid")},
		Spec: volsyncv1alpha1.ReplicationDestinationSpec{
			External: &volsyncv1alpha1.ReplicationDestinationExternalSpec{
				Provider:   provider,
				Parameters: map[string]string{"copyMethod": "Snapshot"},
			},
		},
	}
}

func assertNothingCreated(t *testing.T, c client.Client, ns string) {
	t.Helper()
	ctx := context.Background()
	secrets := &corev1.SecretList{}
	require.NoError(t, c.List(ctx, secrets, client.InNamespace(ns)))
	assert.Empty(t, secrets.Items, "no Ceph secret copy expected")
	sas := &corev1.ServiceAccountList{}
	require.NoError(t, c.List(ctx, sas, client.InNamespace(ns)))
	assert.Empty(t, sas.Items, "no mover ServiceAccount expected")
}

func TestReplicationSourceTrustGate(t *testing.T) {
	tests := []struct {
		name           string
		ns             string
		provider       string
		wantUntrusted  bool
		wantMoverCalls int
		wantPrivileged []bool
	}{
		{name: "untrusted namespace is ignored", ns: untrustedNS, provider: cephRBD, wantUntrusted: true},
		{name: "trusted namespace builds a privileged mover", ns: trustedNS, provider: cephRBD,
			wantMoverCalls: 1, wantPrivileged: []bool{true}},
		{name: "operator namespace is trusted", ns: operatorNS, provider: cephRBD,
			wantMoverCalls: 1, wantPrivileged: []bool{true}},
		{name: "non-Ceph provider is left alone", ns: untrustedNS, provider: "example.com/other"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			b := withRecordingBuilder(t)
			rs := newRS(tt.ns, tt.provider)
			c := newTestClient(t, rs)
			rec := record.NewFakeRecorder(10)
			r := &ReplicationSourceReconciler{Client: c, Log: logr.Discard(),
				EventRecorder: rec, TrustedNamespaces: testTrusted(t)}

			_, err := r.Reconcile(context.Background(),
				ctrl.Request{NamespacedName: types.NamespacedName{Name: rs.Name, Namespace: rs.Namespace}})
			require.NoError(t, err)

			got := &volsyncv1alpha1.ReplicationSource{}
			require.NoError(t, c.Get(context.Background(), client.ObjectKeyFromObject(rs), got))
			var conds []metav1.Condition
			if got.Status != nil {
				conds = got.Status.Conditions
			}
			cond := meta.FindStatusCondition(conds, volsyncv1alpha1.ConditionSynchronizing)
			if tt.wantUntrusted {
				require.NotNil(t, cond)
				assert.Equal(t, metav1.ConditionFalse, cond.Status)
				assert.Equal(t, reasonNamespaceNotTrusted, cond.Reason)
				assert.Len(t, rec.Events, 1)
				assertNothingCreated(t, c, tt.ns)
			} else if cond != nil {
				assert.NotEqual(t, reasonNamespaceNotTrusted, cond.Reason)
			}
			assert.Equal(t, tt.wantMoverCalls, b.calls)
			assert.Equal(t, tt.wantPrivileged, b.privileged)
		})
	}
}

func TestReplicationDestinationTrustGate(t *testing.T) {
	tests := []struct {
		name           string
		ns             string
		provider       string
		wantUntrusted  bool
		wantMoverCalls int
		wantPrivileged []bool
	}{
		{name: "untrusted namespace is ignored", ns: untrustedNS, provider: cephRBD, wantUntrusted: true},
		{name: "trusted namespace builds a privileged mover", ns: trustedNS, provider: cephRBD,
			wantMoverCalls: 1, wantPrivileged: []bool{true}},
		{name: "non-Ceph provider is left alone", ns: untrustedNS, provider: "example.com/other"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			b := withRecordingBuilder(t)
			rd := newRD(tt.ns, tt.provider)
			c := newTestClient(t, rd)
			rec := record.NewFakeRecorder(10)
			r := &ReplicationDestinationReconciler{Client: c, Log: logr.Discard(),
				EventRecorder: rec, TrustedNamespaces: testTrusted(t)}

			_, err := r.Reconcile(context.Background(),
				ctrl.Request{NamespacedName: types.NamespacedName{Name: rd.Name, Namespace: rd.Namespace}})
			require.NoError(t, err)

			got := &volsyncv1alpha1.ReplicationDestination{}
			require.NoError(t, c.Get(context.Background(), client.ObjectKeyFromObject(rd), got))
			var conds []metav1.Condition
			if got.Status != nil {
				conds = got.Status.Conditions
			}
			cond := meta.FindStatusCondition(conds, volsyncv1alpha1.ConditionSynchronizing)
			if tt.wantUntrusted {
				require.NotNil(t, cond)
				assert.Equal(t, reasonNamespaceNotTrusted, cond.Reason)
				assert.Len(t, rec.Events, 1)
				assertNothingCreated(t, c, tt.ns)
			} else if cond != nil {
				assert.NotEqual(t, reasonNamespaceNotTrusted, cond.Reason)
			}
			assert.Equal(t, tt.wantMoverCalls, b.calls)
			assert.Equal(t, tt.wantPrivileged, b.privileged)
		})
	}
}

func TestMarkUntrustedIsIdempotent(t *testing.T) {
	rs := newRS(untrustedNS, cephRBD)
	rs.Status = &volsyncv1alpha1.ReplicationSourceStatus{}
	c := newTestClient(t, rs)
	rec := record.NewFakeRecorder(10)
	ctx := context.Background()

	require.NoError(t, markUntrusted(ctx, c, rec, rs, &rs.Status.Conditions, "not trusted"))
	require.NoError(t, markUntrusted(ctx, c, rec, rs, &rs.Status.Conditions, "not trusted"))
	assert.Len(t, rec.Events, 1, "event and status write only when the condition changes")
}

func makeOwnedMoverResources(t *testing.T, s *runtime.Scheme, owner client.Object, includeNetPol bool) []client.Object {
	t.Helper()
	ns := owner.GetNamespace()
	objs := []client.Object{
		&batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: "mover-job", Namespace: ns}},
		&corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "volsync-csi-secret", Namespace: ns}},
		&corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "volsync-csi-config", Namespace: ns}},
		&rbacv1.RoleBinding{ObjectMeta: metav1.ObjectMeta{Name: "mover-rb", Namespace: ns}},
		&rbacv1.Role{ObjectMeta: metav1.ObjectMeta{Name: "mover-role", Namespace: ns}},
		&corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: "mover-sa", Namespace: ns}},
		&corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: "mover-svc", Namespace: ns}},
	}
	if includeNetPol {
		objs = append(objs, &networkingv1.NetworkPolicy{
			ObjectMeta: metav1.ObjectMeta{Name: "mover-np", Namespace: ns},
		})
	}
	for _, obj := range objs {
		require.NoError(t, ctrl.SetControllerReference(owner, obj, s))
	}
	return objs
}

func TestUntrustedRevokesExistingResources(t *testing.T) {
	t.Run("ReplicationSource", func(t *testing.T) {
		b := withRecordingBuilder(t)
		s := newTestScheme(t)
		rs := newRS(untrustedNS, cephRBD)
		owned := makeOwnedMoverResources(t, s, rs, false)
		unrelatedSecret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: unrelatedSecretName, Namespace: untrustedNS}}
		unrelatedPVC := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: "data", Namespace: untrustedNS}}
		require.NoError(t, ctrl.SetControllerReference(rs, unrelatedPVC, s))

		allObjs := append([]client.Object{rs, unrelatedSecret, unrelatedPVC}, owned...)
		c := newTestClient(t, allObjs...)
		rec := record.NewFakeRecorder(10)
		r := &ReplicationSourceReconciler{
			Client: c, Log: logr.Discard(), EventRecorder: rec, TrustedNamespaces: testTrusted(t),
		}

		_, err := r.Reconcile(context.Background(),
			ctrl.Request{NamespacedName: types.NamespacedName{Name: rs.Name, Namespace: rs.Namespace}})
		require.NoError(t, err)
		assert.Equal(t, 0, b.calls)

		ctx := context.Background()
		var jobs batchv1.JobList
		require.NoError(t, c.List(ctx, &jobs, client.InNamespace(untrustedNS)))
		assert.Empty(t, jobs.Items)

		var secrets corev1.SecretList
		require.NoError(t, c.List(ctx, &secrets, client.InNamespace(untrustedNS)))
		require.Len(t, secrets.Items, 1)
		assert.Equal(t, unrelatedSecretName, secrets.Items[0].Name)

		var cms corev1.ConfigMapList
		require.NoError(t, c.List(ctx, &cms, client.InNamespace(untrustedNS)))
		assert.Empty(t, cms.Items)

		var rbs rbacv1.RoleBindingList
		require.NoError(t, c.List(ctx, &rbs, client.InNamespace(untrustedNS)))
		assert.Empty(t, rbs.Items)

		var roles rbacv1.RoleList
		require.NoError(t, c.List(ctx, &roles, client.InNamespace(untrustedNS)))
		assert.Empty(t, roles.Items)

		var sas corev1.ServiceAccountList
		require.NoError(t, c.List(ctx, &sas, client.InNamespace(untrustedNS)))
		assert.Empty(t, sas.Items)

		var svcs corev1.ServiceList
		require.NoError(t, c.List(ctx, &svcs, client.InNamespace(untrustedNS)))
		assert.Empty(t, svcs.Items)

		var pvcs corev1.PersistentVolumeClaimList
		require.NoError(t, c.List(ctx, &pvcs, client.InNamespace(untrustedNS)))
		assert.Len(t, pvcs.Items, 1, "owned PVCs must not be deleted")
	})

	t.Run("ReplicationDestination", func(t *testing.T) {
		b := withRecordingBuilder(t)
		s := newTestScheme(t)
		rd := newRD(untrustedNS, cephRBD)
		owned := makeOwnedMoverResources(t, s, rd, true)
		unrelatedSecret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: unrelatedSecretName, Namespace: untrustedNS}}

		allObjs := append([]client.Object{rd, unrelatedSecret}, owned...)
		c := newTestClient(t, allObjs...)
		rec := record.NewFakeRecorder(10)
		r := &ReplicationDestinationReconciler{
			Client: c, Log: logr.Discard(), EventRecorder: rec, TrustedNamespaces: testTrusted(t),
		}

		_, err := r.Reconcile(context.Background(),
			ctrl.Request{NamespacedName: types.NamespacedName{Name: rd.Name, Namespace: rd.Namespace}})
		require.NoError(t, err)
		assert.Equal(t, 0, b.calls)

		ctx := context.Background()
		var jobs batchv1.JobList
		require.NoError(t, c.List(ctx, &jobs, client.InNamespace(untrustedNS)))
		assert.Empty(t, jobs.Items)

		var secrets corev1.SecretList
		require.NoError(t, c.List(ctx, &secrets, client.InNamespace(untrustedNS)))
		require.Len(t, secrets.Items, 1)
		assert.Equal(t, unrelatedSecretName, secrets.Items[0].Name)

		var rbs rbacv1.RoleBindingList
		require.NoError(t, c.List(ctx, &rbs, client.InNamespace(untrustedNS)))
		assert.Empty(t, rbs.Items)

		var roles rbacv1.RoleList
		require.NoError(t, c.List(ctx, &roles, client.InNamespace(untrustedNS)))
		assert.Empty(t, roles.Items)

		var sas corev1.ServiceAccountList
		require.NoError(t, c.List(ctx, &sas, client.InNamespace(untrustedNS)))
		assert.Empty(t, sas.Items)

		var netPols networkingv1.NetworkPolicyList
		require.NoError(t, c.List(ctx, &netPols, client.InNamespace(untrustedNS)))
		assert.Empty(t, netPols.Items)
	})
}
