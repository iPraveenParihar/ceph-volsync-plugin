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
	"fmt"

	volsyncv1alpha1 "github.com/backube/volsync/api/v1alpha1"
	"github.com/go-logr/logr"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// reasonNamespaceNotTrusted is the condition and event reason used when a
// ReplicationSource/Destination lives in a namespace that is not trusted.
const reasonNamespaceNotTrusted = "NamespaceNotTrusted"

// cleanupUntrustedResources revokes operator-owned mover resources for an
// object in an untrusted namespace (e.g., on upgrade or after a namespace is
// removed from the allowlist) without constructing a privileged mover.
// PVCs and VolumeSnapshots are preserved to avoid deleting user data.
func cleanupUntrustedResources(ctx context.Context, c client.Client,
	logger logr.Logger, owner client.Object, includeNetworkPolicy bool) error {
	if owner.GetUID() == "" {
		return nil
	}

	bg := client.PropagationPolicy(metav1.DeletePropagationBackground)

	var jobs batchv1.JobList
	if err := cleanupOwned(ctx, c, logger, owner, "Job", &jobs, func() []batchv1.Job { return jobs.Items }, bg); err != nil {
		return err
	}

	var secrets corev1.SecretList
	if err := cleanupOwned(ctx, c, logger, owner, "Secret", &secrets, func() []corev1.Secret { return secrets.Items }); err != nil {
		return err
	}

	var configMaps corev1.ConfigMapList
	if err := cleanupOwned(ctx, c, logger, owner, "ConfigMap", &configMaps, func() []corev1.ConfigMap { return configMaps.Items }); err != nil {
		return err
	}

	var roleBindings rbacv1.RoleBindingList
	if err := cleanupOwned(ctx, c, logger, owner, "RoleBinding", &roleBindings, func() []rbacv1.RoleBinding { return roleBindings.Items }); err != nil {
		return err
	}

	var roles rbacv1.RoleList
	if err := cleanupOwned(ctx, c, logger, owner, "Role", &roles, func() []rbacv1.Role { return roles.Items }); err != nil {
		return err
	}

	var serviceAccounts corev1.ServiceAccountList
	if err := cleanupOwned(ctx, c, logger, owner, "ServiceAccount", &serviceAccounts, func() []corev1.ServiceAccount { return serviceAccounts.Items }); err != nil {
		return err
	}

	var services corev1.ServiceList
	if err := cleanupOwned(ctx, c, logger, owner, "Service", &services, func() []corev1.Service { return services.Items }); err != nil {
		return err
	}

	if includeNetworkPolicy {
		var netPols networkingv1.NetworkPolicyList
		if err := cleanupOwned(ctx, c, logger, owner, "NetworkPolicy", &netPols, func() []networkingv1.NetworkPolicy { return netPols.Items }); err != nil {
			return err
		}
	}

	return nil
}

func cleanupOwned[T any, PT interface {
	*T
	client.Object
}](ctx context.Context, c client.Client, logger logr.Logger, owner client.Object,
	kind string, list client.ObjectList, items func() []T, opts ...client.DeleteOption) error {
	if err := c.List(ctx, list, client.InNamespace(owner.GetNamespace())); err != nil {
		return fmt.Errorf("list %s in %s: %w", kind, owner.GetNamespace(), err)
	}
	s := items()
	for i := range s {
		obj := PT(&s[i])
		if !metav1.IsControlledBy(obj, owner) || !obj.GetDeletionTimestamp().IsZero() {
			continue
		}
		if err := c.Delete(ctx, obj, opts...); client.IgnoreNotFound(err) != nil {
			return fmt.Errorf("delete %s %s/%s: %w", kind, obj.GetNamespace(), obj.GetName(), err)
		}
		logger.Info("Deleted resource owned by object in untrusted namespace",
			"kind", kind, "name", obj.GetName(), "namespace", obj.GetNamespace())
	}
	return nil
}

// markUntrusted records why the object is ignored, without creating any
// mover resources. The caller must not requeue: changing the allowlist
// restarts the operator, which reconciles every object again.
func markUntrusted(ctx context.Context, c client.Client, rec record.EventRecorder,
	obj client.Object, conds *[]metav1.Condition, reason string) error {
	changed := meta.SetStatusCondition(conds, metav1.Condition{
		Type:               volsyncv1alpha1.ConditionSynchronizing,
		Status:             metav1.ConditionFalse,
		Reason:             reasonNamespaceNotTrusted,
		Message:            reason,
		ObservedGeneration: obj.GetGeneration(),
	})
	if !changed {
		return nil
	}
	if rec != nil {
		rec.Event(obj, corev1.EventTypeWarning, reasonNamespaceNotTrusted, reason)
	}
	return c.Status().Update(ctx, obj)
}
