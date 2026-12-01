// Copyright 2026 The Casdoor Authors. All Rights Reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package controller

import (
	"context"
	"fmt"
	"sync"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	operatorv1alpha1 "github.com/casdoor/casdoor-operator/api/v1alpha1"
	"github.com/casdoor/casdoor-operator/internal/casdoor"
)

// The helpers in this file use the "rel" prefix so they cannot collide with the helpers of
// the baseline specs in the other _test.go files of the package.

func relNamespace() string {
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "rel-"}}
	Expect(k8sClient.Create(context.Background(), ns)).To(Succeed())
	return ns.Name
}

func relCreateSecret(ctx context.Context, namespace, name string, data map[string]string) {
	Expect(k8sClient.Create(ctx, &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: namespace},
		StringData: data,
	})).To(Succeed())
}

func relKey(namespace, name string) client.ObjectKey {
	return client.ObjectKey{Namespace: namespace, Name: name}
}

func relCondition(obj client.Object, conditionType string) func() *metav1.Condition {
	return func() *metav1.Condition {
		if err := k8sClient.Get(context.Background(), client.ObjectKeyFromObject(obj), obj); err != nil {
			return nil
		}
		var conditions []metav1.Condition
		switch typed := obj.(type) {
		case *operatorv1alpha1.Casdoor:
			conditions = typed.Status.Conditions
		case *operatorv1alpha1.CasdoorOrganization:
			conditions = typed.Status.Conditions
		case *operatorv1alpha1.CasdoorApplication:
			conditions = typed.Status.Conditions
		}
		return meta.FindStatusCondition(conditions, conditionType)
	}
}

func relReason(obj client.Object, conditionType string) func() string {
	return func() string {
		if condition := relCondition(obj, conditionType)(); condition != nil {
			return condition.Reason
		}
		return ""
	}
}

// relMarkDeploymentReady mirrors the manual status update the envtest suite uses in place of
// the real deployment controller.
func relMarkDeploymentReady(ctx context.Context, namespace, name string) {
	deployment := &appsv1.Deployment{}
	Eventually(func() error {
		return k8sClient.Get(ctx, relKey(namespace, name), deployment)
	}, timeout, interval).Should(Succeed())
	deployment.Status = appsv1.DeploymentStatus{
		ObservedGeneration: deployment.Generation,
		Replicas:           1,
		UpdatedReplicas:    1,
		ReadyReplicas:      1,
		AvailableReplicas:  1,
	}
	Expect(k8sClient.Status().Update(ctx, deployment)).To(Succeed())
}

// relManagedCasdoorWithAPICredentials creates a Casdoor that consumes a user-provided
// credentials Secret containing the fake's client credentials and waits until its APIReady
// condition is True, so referencing objects can connect immediately.
func relManagedCasdoorWithAPICredentials(ctx context.Context, namespace, casdoorName, secretName string) *operatorv1alpha1.Casdoor {
	relCreateSecret(ctx, namespace, secretName, map[string]string{
		clientIdKey:     fakeClientId,
		clientSecretKey: fakeClientSecret,
	})
	cr := &operatorv1alpha1.Casdoor{
		ObjectMeta: metav1.ObjectMeta{Name: casdoorName, Namespace: namespace},
		Spec: operatorv1alpha1.CasdoorSpec{
			Database:                operatorv1alpha1.DatabaseSpec{Driver: operatorv1alpha1.DriverSQLite},
			APICredentialsSecretRef: &corev1.LocalObjectReference{Name: secretName},
		},
	}
	Expect(k8sClient.Create(ctx, cr)).To(Succeed())
	Eventually(relReason(cr, operatorv1alpha1.ConditionAPIReady), timeout, interval).Should(Equal(reasonAvailable))
	return cr
}

var _ = Describe("Reliability: API credential bootstrap", func() {
	var ctx context.Context

	BeforeEach(func() {
		ctx = context.Background()
		fake.setDown(false)
		fake.clearUpdateFailure()
	})

	AfterEach(func() {
		fake.setDown(false)
		fake.clearUpdateFailure()
	})

	It("reports a wrong admin password truthfully and does not repeatedly log in (A2)", func() {
		namespace := relNamespace()
		relCreateSecret(ctx, namespace, "rel-admin-wrong", map[string]string{"password": "rel-wrong-password"})
		cr := &operatorv1alpha1.Casdoor{
			ObjectMeta: metav1.ObjectMeta{Name: "rel-cd-wrong", Namespace: namespace},
			Spec: operatorv1alpha1.CasdoorSpec{
				Database:                   operatorv1alpha1.DatabaseSpec{Driver: operatorv1alpha1.DriverSQLite},
				InitAdminPasswordSecretRef: secretRef("rel-admin-wrong", "password"),
			},
		}
		Expect(k8sClient.Create(ctx, cr)).To(Succeed())
		relMarkDeploymentReady(ctx, namespace, "rel-cd-wrong")

		Eventually(relReason(cr, operatorv1alpha1.ConditionAPIReady), timeout, interval).
			Should(Equal("BootstrapFailed"))
		condition := relCondition(cr, operatorv1alpha1.ConditionAPIReady)()
		Expect(condition.Status).To(Equal(metav1.ConditionFalse))
		Expect(condition.Message).To(ContainSubstring("password or code is incorrect"))
		Expect(fake.lastLoginPasswordValue()).To(Equal("rel-wrong-password"))

		// No credentials Secret and no status pointer were written.
		credentialSecret := &corev1.Secret{}
		Expect(apierrors.IsNotFound(k8sClient.Get(ctx, relKey(namespace, "rel-cd-wrong-api-credentials"), credentialSecret))).
			To(BeTrue())
		updated := &operatorv1alpha1.Casdoor{}
		Expect(k8sClient.Get(ctx, relKey(namespace, "rel-cd-wrong"), updated)).To(Succeed())
		Expect(updated.Status.APICredentialsSecretName).To(BeEmpty())

		// Event-driven reconciles must not produce another login inside the backoff window.
		loginCount := fake.loginAttempts()
		time.Sleep(2 * time.Second)
		Expect(fake.loginAttempts()).To(Equal(loginCount), "bootstrap login was retried faster than the backoff allows")
	})

	It("rebootstraps without intervention after the admin password Secret is corrected (A3)", func() {
		namespace := relNamespace()
		adminSecretName := "rel-admin-fix"
		relCreateSecret(ctx, namespace, adminSecretName, map[string]string{"password": "rel-wrong-then-correct"})
		cr := &operatorv1alpha1.Casdoor{
			ObjectMeta: metav1.ObjectMeta{Name: "rel-cd-fix", Namespace: namespace},
			Spec: operatorv1alpha1.CasdoorSpec{
				Database:                   operatorv1alpha1.DatabaseSpec{Driver: operatorv1alpha1.DriverSQLite},
				InitAdminPasswordSecretRef: secretRef(adminSecretName, "password"),
			},
		}
		Expect(k8sClient.Create(ctx, cr)).To(Succeed())
		relMarkDeploymentReady(ctx, namespace, "rel-cd-fix")

		Eventually(relReason(cr, operatorv1alpha1.ConditionAPIReady), timeout, interval).
			Should(Equal("BootstrapFailed"))

		// Correct the password in the referenced Secret; the Secret watch enqueues the Casdoor.
		adminSecret := &corev1.Secret{}
		Expect(k8sClient.Get(ctx, relKey(namespace, adminSecretName), adminSecret)).To(Succeed())
		adminSecret.Data["password"] = []byte(fakeAdminPassword)
		Expect(k8sClient.Update(ctx, adminSecret)).To(Succeed())

		Eventually(relReason(cr, operatorv1alpha1.ConditionAPIReady), 20*time.Second, interval).
			Should(Equal(reasonAvailable))
		Expect(fake.lastLoginPasswordValue()).To(Equal(fakeAdminPassword))

		credentialSecret := &corev1.Secret{}
		Eventually(func() error {
			return k8sClient.Get(ctx, relKey(namespace, "rel-cd-fix-api-credentials"), credentialSecret)
		}, timeout, interval).Should(Succeed())
		Expect(string(credentialSecret.Data[clientIdKey])).To(Equal(fakeClientId))
		Expect(string(credentialSecret.Data[clientSecretKey])).To(Equal(fakeClientSecret))
		Expect(metav1.IsControlledBy(credentialSecret, cr)).To(BeTrue())

		updated := &operatorv1alpha1.Casdoor{}
		Expect(k8sClient.Get(ctx, relKey(namespace, "rel-cd-fix"), updated)).To(Succeed())
		Expect(updated.Status.APICredentialsSecretName).To(Equal("rel-cd-fix-api-credentials"))
	})
})

var _ = Describe("Reliability: object sync, failure recovery and deletion", func() {
	var ctx context.Context

	BeforeEach(func() {
		ctx = context.Background()
		fake.setDown(false)
		fake.clearUpdateFailure()
	})

	AfterEach(func() {
		fake.setDown(false)
		fake.clearUpdateFailure()
	})

	It("preserves the last successful content when an update fails and retries to Synced (A5)", func() {
		namespace := relNamespace()
		relManagedCasdoorWithAPICredentials(ctx, namespace, "rel-cd-a5", "rel-api-a5")

		orgName := "rel-org-a5-" + namespace
		org := &operatorv1alpha1.CasdoorOrganization{
			ObjectMeta: metav1.ObjectMeta{Name: orgName, Namespace: namespace},
			Spec: operatorv1alpha1.CasdoorOrganizationSpec{
				CasdoorRef:   operatorv1alpha1.CasdoorReference{Name: "rel-cd-a5"},
				DisplayName:  "Before",
				PasswordType: "bcrypt",
			},
		}
		Expect(k8sClient.Create(ctx, org)).To(Succeed())
		Eventually(relReason(org, operatorv1alpha1.ConditionReady), timeout, interval).Should(Equal(reasonSynced))
		Expect(fake.get(casdoor.KindOrganization, "admin/"+orgName)).To(
			HaveKeyWithValue("displayName", "Before"))

		fake.setUpdateFailure("rel injected update failure")

		patch := client.MergeFrom(org.DeepCopy())
		org.Spec.DisplayName = "After"
		Expect(k8sClient.Patch(ctx, org, patch)).To(Succeed())

		Eventually(relReason(org, operatorv1alpha1.ConditionReady), timeout, interval).
			Should(Equal(reasonSyncFailed))
		Expect(relCondition(org, operatorv1alpha1.ConditionReady)().Message).
			To(ContainSubstring("rel injected update failure"))

		// The failed update was not stored: the Casdoor side keeps the previous complete content.
		Consistently(func() interface{} {
			return fake.get(casdoor.KindOrganization, "admin/"+orgName)["displayName"]
		}, time.Second, 200*time.Millisecond).Should(Equal("Before"))

		fake.clearUpdateFailure()
		Eventually(relReason(org, operatorv1alpha1.ConditionReady), 20*time.Second, interval).
			Should(Equal(reasonSynced))
		Eventually(func() interface{} {
			return fake.get(casdoor.KindOrganization, "admin/"+orgName)["displayName"]
		}, timeout, interval).Should(Equal("After"))
	})

	It("reports WaitingForCasdoor while the instance is unreachable and returns to Synced (A8)", func() {
		namespace := relNamespace()
		relManagedCasdoorWithAPICredentials(ctx, namespace, "rel-cd-a8", "rel-api-a8")

		orgName := "rel-org-a8-" + namespace
		appName := "rel-app-a8-" + namespace
		org := &operatorv1alpha1.CasdoorOrganization{
			ObjectMeta: metav1.ObjectMeta{Name: orgName, Namespace: namespace},
			Spec: operatorv1alpha1.CasdoorOrganizationSpec{
				CasdoorRef:  operatorv1alpha1.CasdoorReference{Name: "rel-cd-a8"},
				DisplayName: "OrgA8",
			},
		}
		app := &operatorv1alpha1.CasdoorApplication{
			ObjectMeta: metav1.ObjectMeta{Name: appName, Namespace: namespace},
			Spec: operatorv1alpha1.CasdoorApplicationSpec{
				CasdoorRef:   operatorv1alpha1.CasdoorReference{Name: "rel-cd-a8"},
				Organization: "built-in",
				RedirectUris: []string{"https://a8.example/callback"},
			},
		}
		Expect(k8sClient.Create(ctx, org)).To(Succeed())
		Expect(k8sClient.Create(ctx, app)).To(Succeed())
		Eventually(relReason(org, operatorv1alpha1.ConditionReady), timeout, interval).Should(Equal(reasonSynced))
		Eventually(relReason(app, operatorv1alpha1.ConditionReady), timeout, interval).Should(Equal(reasonSynced))

		fake.setDown(true)

		orgPatch := client.MergeFrom(org.DeepCopy())
		org.Spec.DisplayName = "OrgA8-changed"
		Expect(k8sClient.Patch(ctx, org, orgPatch)).To(Succeed())

		appPatch := client.MergeFrom(app.DeepCopy())
		app.Spec.DisplayName = "AppA8-changed"
		Expect(k8sClient.Patch(ctx, app, appPatch)).To(Succeed())

		Eventually(relReason(org, operatorv1alpha1.ConditionReady), 15*time.Second, interval).
			Should(Equal(reasonWaiting))
		Expect(relCondition(org, operatorv1alpha1.ConditionReady)().Status).To(Equal(metav1.ConditionFalse))
		Expect(relCondition(org, operatorv1alpha1.ConditionReady)().Message).To(ContainSubstring("HTTP 503"))

		Eventually(relReason(app, operatorv1alpha1.ConditionReady), 15*time.Second, interval).
			Should(Equal(reasonWaiting))
		Expect(relCondition(app, operatorv1alpha1.ConditionReady)().Message).To(ContainSubstring("HTTP 503"))

		fake.setDown(false)

		Eventually(relReason(org, operatorv1alpha1.ConditionReady), 30*time.Second, interval).
			Should(Equal(reasonSynced))
		Eventually(relReason(app, operatorv1alpha1.ConditionReady), 30*time.Second, interval).
			Should(Equal(reasonSynced))
		Eventually(func() interface{} {
			return fake.get(casdoor.KindOrganization, "admin/"+orgName)["displayName"]
		}, timeout, interval).Should(Equal("OrgA8-changed"))
		Eventually(func() interface{} {
			return fake.get(casdoor.KindApplication, "admin/"+appName)["displayName"]
		}, timeout, interval).Should(Equal("AppA8-changed"))
	})

	It("releases finalizers when the instance is missing or the object never synced (A6)", func() {
		namespace := relNamespace()

		// Organization referencing a Casdoor object that does not exist.
		missingOrg := &operatorv1alpha1.CasdoorOrganization{
			ObjectMeta: metav1.ObjectMeta{Name: "rel-org-missing-" + namespace, Namespace: namespace},
			Spec: operatorv1alpha1.CasdoorOrganizationSpec{
				CasdoorRef:     operatorv1alpha1.CasdoorReference{Name: "rel-no-such-cd"},
				DeletionPolicy: operatorv1alpha1.DeletionPolicyDelete,
			},
		}
		Expect(k8sClient.Create(ctx, missingOrg)).To(Succeed())
		Eventually(relReason(missingOrg, operatorv1alpha1.ConditionReady), timeout, interval).
			Should(Equal(reasonWaiting))
		Expect(k8sClient.Delete(ctx, missingOrg)).To(Succeed())
		Eventually(func() bool {
			return apierrors.IsNotFound(k8sClient.Get(ctx, relKey(namespace, missingOrg.Name), missingOrg))
		}, timeout, interval).Should(BeTrue())

		// Existing Casdoor with no credentials at all; the organization never syncs.
		casdoorWithoutCredentials := &operatorv1alpha1.Casdoor{
			ObjectMeta: metav1.ObjectMeta{Name: "rel-cd-nocreds", Namespace: namespace},
			Spec: operatorv1alpha1.CasdoorSpec{
				Database: operatorv1alpha1.DatabaseSpec{Driver: operatorv1alpha1.DriverSQLite},
			},
		}
		Expect(k8sClient.Create(ctx, casdoorWithoutCredentials)).To(Succeed())
		Eventually(relReason(casdoorWithoutCredentials, operatorv1alpha1.ConditionAPIReady), timeout, interval).
			Should(Equal("NoCredentials"))

		neverSyncedOrg := &operatorv1alpha1.CasdoorOrganization{
			ObjectMeta: metav1.ObjectMeta{Name: "rel-org-never-" + namespace, Namespace: namespace},
			Spec: operatorv1alpha1.CasdoorOrganizationSpec{
				CasdoorRef:     operatorv1alpha1.CasdoorReference{Name: "rel-cd-nocreds"},
				DeletionPolicy: operatorv1alpha1.DeletionPolicyDelete,
			},
		}
		Expect(k8sClient.Create(ctx, neverSyncedOrg)).To(Succeed())
		Eventually(relReason(neverSyncedOrg, operatorv1alpha1.ConditionReady), timeout, interval).
			Should(Equal(reasonWaiting))
		Expect(relCondition(neverSyncedOrg, operatorv1alpha1.ConditionReady)().Message).
			To(ContainSubstring("no API credentials yet"))
		Expect(k8sClient.Delete(ctx, neverSyncedOrg)).To(Succeed())
		Eventually(func() bool {
			return apierrors.IsNotFound(k8sClient.Get(ctx, relKey(namespace, neverSyncedOrg.Name), neverSyncedOrg))
		}, timeout, interval).Should(BeTrue())

		// Application referencing a missing instance, with the default Delete policy.
		missingApp := &operatorv1alpha1.CasdoorApplication{
			ObjectMeta: metav1.ObjectMeta{Name: "rel-app-missing-" + namespace, Namespace: namespace},
			Spec: operatorv1alpha1.CasdoorApplicationSpec{
				CasdoorRef:     operatorv1alpha1.CasdoorReference{Name: "rel-no-such-cd"},
				Organization:   "built-in",
				DeletionPolicy: operatorv1alpha1.DeletionPolicyDelete,
			},
		}
		Expect(k8sClient.Create(ctx, missingApp)).To(Succeed())
		Eventually(relReason(missingApp, operatorv1alpha1.ConditionReady), timeout, interval).
			Should(Equal(reasonWaiting))
		Expect(k8sClient.Delete(ctx, missingApp)).To(Succeed())
		Eventually(func() bool {
			return apierrors.IsNotFound(k8sClient.Get(ctx, relKey(namespace, missingApp.Name), missingApp))
		}, timeout, interval).Should(BeTrue())
	})

	It("syncs many organizations and applications on one instance concurrently (A7)", func() {
		namespace := relNamespace()
		relCreateSecret(ctx, namespace, "rel-admin-conc", map[string]string{"password": fakeAdminPassword})
		cr := &operatorv1alpha1.Casdoor{
			ObjectMeta: metav1.ObjectMeta{Name: "rel-cd-conc", Namespace: namespace},
			Spec: operatorv1alpha1.CasdoorSpec{
				Database:                   operatorv1alpha1.DatabaseSpec{Driver: operatorv1alpha1.DriverSQLite},
				InitAdminPasswordSecretRef: secretRef("rel-admin-conc", "password"),
			},
		}
		Expect(k8sClient.Create(ctx, cr)).To(Succeed())

		const count = 4
		orgs := make([]*operatorv1alpha1.CasdoorOrganization, 0, count)
		apps := make([]*operatorv1alpha1.CasdoorApplication, 0, count)
		createErrors := make(chan error, 2*count)
		var wg sync.WaitGroup
		for i := 0; i < count; i++ {
			org := &operatorv1alpha1.CasdoorOrganization{
				ObjectMeta: metav1.ObjectMeta{
					Name:      fmt.Sprintf("rel-conc-org-%d-%s", i, namespace),
					Namespace: namespace,
				},
				Spec: operatorv1alpha1.CasdoorOrganizationSpec{
					CasdoorRef:  operatorv1alpha1.CasdoorReference{Name: "rel-cd-conc"},
					DisplayName: fmt.Sprintf("ConcOrg%d", i),
				},
			}
			app := &operatorv1alpha1.CasdoorApplication{
				ObjectMeta: metav1.ObjectMeta{
					Name:      fmt.Sprintf("rel-conc-app-%d-%s", i, namespace),
					Namespace: namespace,
				},
				Spec: operatorv1alpha1.CasdoorApplicationSpec{
					CasdoorRef:   operatorv1alpha1.CasdoorReference{Name: "rel-cd-conc"},
					Organization: "built-in",
					RedirectUris: []string{fmt.Sprintf("https://conc-app-%d.example/callback", i)},
				},
			}
			orgs = append(orgs, org)
			apps = append(apps, app)
			wg.Add(2)
			go func(o *operatorv1alpha1.CasdoorOrganization) {
				defer wg.Done()
				createErrors <- k8sClient.Create(ctx, o)
			}(org)
			go func(a *operatorv1alpha1.CasdoorApplication) {
				defer wg.Done()
				createErrors <- k8sClient.Create(ctx, a)
			}(app)
		}
		wg.Wait()
		close(createErrors)
		for err := range createErrors {
			Expect(err).NotTo(HaveOccurred())
		}

		relMarkDeploymentReady(ctx, namespace, "rel-cd-conc")

		for _, org := range orgs {
			Eventually(relReason(org, operatorv1alpha1.ConditionReady), 30*time.Second, interval).
				Should(Equal(reasonSynced), "organization %s did not sync", org.Name)
		}
		for _, app := range apps {
			Eventually(relReason(app, operatorv1alpha1.ConditionReady), 30*time.Second, interval).
				Should(Equal(reasonSynced), "application %s did not sync", app.Name)
		}

		for i, org := range orgs {
			Expect(fake.get(casdoor.KindOrganization, "admin/"+org.Name)).NotTo(BeNil())
			Expect(fake.get(casdoor.KindOrganization, "admin/"+org.Name)).To(
				HaveKeyWithValue("displayName", fmt.Sprintf("ConcOrg%d", i)))
		}
		for _, app := range apps {
			obj := fake.get(casdoor.KindApplication, "admin/"+app.Name)
			Expect(obj).NotTo(BeNil())
			Expect(obj).To(HaveKeyWithValue("organization", "built-in"))
			appSecret := &corev1.Secret{}
			Expect(k8sClient.Get(ctx, relKey(namespace, credentialsSecretName(app)), appSecret)).To(Succeed())
			Expect(appSecret.Data[clientIdKey]).NotTo(BeEmpty())
			Expect(appSecret.Data[clientSecretKey]).NotTo(BeEmpty())
		}

		// The instance credentials Secret is written once with the bootstrapped content and
		// is not rewritten by the concurrent object syncs.
		credentialSecret := &corev1.Secret{}
		Eventually(func() error {
			return k8sClient.Get(ctx, relKey(namespace, "rel-cd-conc-api-credentials"), credentialSecret)
		}, timeout, interval).Should(Succeed())
		Expect(string(credentialSecret.Data[clientIdKey])).To(Equal(fakeClientId))
		Expect(string(credentialSecret.Data[clientSecretKey])).To(Equal(fakeClientSecret))
		resourceVersion := credentialSecret.ResourceVersion
		time.Sleep(2 * time.Second)
		Expect(k8sClient.Get(ctx, relKey(namespace, "rel-cd-conc-api-credentials"), credentialSecret)).To(Succeed())
		Expect(credentialSecret.ResourceVersion).To(Equal(resourceVersion))

		// Exactly one bootstrap login happened; concurrent references do not trigger more.
		loginCount := fake.loginAttempts()
		time.Sleep(2 * time.Second)
		Expect(fake.loginAttempts()).To(Equal(loginCount))
	})
})
