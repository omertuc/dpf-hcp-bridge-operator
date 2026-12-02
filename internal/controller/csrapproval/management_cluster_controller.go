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

package csrapproval

import (
	"bytes"
	"context"
	"crypto/x509"
	"encoding/pem"
	"fmt"
	"strings"

	certificatesv1 "k8s.io/api/certificates/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/client-go/kubernetes"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"

	dpuservicev1alpha1 "github.com/nvidia/doca-platform/api/dpuservice/v1alpha1"
	dpuprovisioningv1alpha1 "github.com/nvidia/doca-platform/api/provisioning/v1alpha1"
	"github.com/rh-ecosystem-edge/dpf-hcp-provisioner-operator/internal/common"
)

const (
	dpuAgentCSRCommonNamePrefix = "da-"
	dpuAgentCSROrganization     = "dpu-agents"
	dpuAgentCSRApprovalReason   = "DPUAgentApproved"
)

// ManagementClusterCSRReconciler approves DPU Agent client certificates on the
// management cluster. It is deliberately separate from CSRApprovalReconciler,
// which approves kubelet CSRs in HostedClusters.
type ManagementClusterCSRReconciler struct {
	Client        client.Client
	APIReader     client.Reader
	KubernetesAPI kubernetes.Interface
}

func (r *ManagementClusterCSRReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	logger := log.FromContext(ctx)
	csr := &certificatesv1.CertificateSigningRequest{}
	if err := r.Client.Get(ctx, req.NamespacedName, csr); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !IsPending(csr) || csr.Spec.SignerName != certificatesv1.KubeAPIServerClientSignerName {
		return ctrl.Result{}, nil
	}

	dpuName, reason, err := r.validateDPUAgentCSR(ctx, csr)
	if err != nil {
		return ctrl.Result{}, err
	}
	if reason != "" {
		logger.V(1).Info("Leaving management-cluster CSR pending", "csr", csr.Name, "reason", reason)
		return ctrl.Result{}, nil
	}

	approved := csr.DeepCopy()
	approved.Status.Conditions = append(approved.Status.Conditions, certificatesv1.CertificateSigningRequestCondition{
		Type:               certificatesv1.CertificateApproved,
		Status:             corev1.ConditionTrue,
		Reason:             dpuAgentCSRApprovalReason,
		Message:            fmt.Sprintf("Approved DPU Agent client certificate for DPU %s", dpuName),
		LastUpdateTime:     metav1.Now(),
		LastTransitionTime: metav1.Now(),
	})
	_, err = r.KubernetesAPI.CertificatesV1().CertificateSigningRequests().UpdateApproval(
		ctx, csr.Name, approved, metav1.UpdateOptions{},
	)
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("approving management-cluster CSR %q: %w", csr.Name, err)
	}

	logger.Info("Approved DPU Agent management-cluster CSR", "csr", csr.Name, "dpu", dpuName)
	return ctrl.Result{}, nil
}

func (r *ManagementClusterCSRReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		Named("management-cluster-csr-approval").
		For(&certificatesv1.CertificateSigningRequest{}, builder.WithPredicates(predicate.NewPredicateFuncs(func(obj client.Object) bool {
			csr, ok := obj.(*certificatesv1.CertificateSigningRequest)
			return ok && IsPending(csr) && csr.Spec.SignerName == certificatesv1.KubeAPIServerClientSignerName
		}))).
		Complete(r)
}

// validateDPUAgentCSR returns a DPU name for an approvable request. Invalid or
// unrelated requests return a reason and remain pending; API failures are
// returned so the controller retries them.
func (r *ManagementClusterCSRReconciler) validateDPUAgentCSR(
	ctx context.Context,
	csr *certificatesv1.CertificateSigningRequest,
) (string, string, error) {
	reader := r.APIReader
	if reader == nil {
		reader = r.Client
	}

	request, reason := parseDPUAgentCSR(csr)
	if reason != "" {
		return "", reason, nil
	}
	dpuName := strings.TrimPrefix(request.Subject.CommonName, dpuAgentCSRCommonNamePrefix)

	saNamespace, saName, ok := splitServiceAccountUsername(csr.Spec.Username)
	if !ok {
		return "", "requester is not a ServiceAccount", nil
	}
	if csr.Spec.UID == "" {
		return "", "requester UID is empty", nil
	}

	serviceAccount := &corev1.ServiceAccount{}
	if err := reader.Get(ctx, client.ObjectKey{Namespace: saNamespace, Name: saName}, serviceAccount); err != nil {
		if apierrors.IsNotFound(err) {
			return "", fmt.Sprintf("requesting ServiceAccount %s/%s no longer exists", saNamespace, saName), nil
		}
		return "", "", fmt.Errorf("getting requesting ServiceAccount %s/%s: %w", saNamespace, saName, err)
	}
	if csr.Spec.UID != string(serviceAccount.UID) {
		return "", "requester UID does not match the current ServiceAccount", nil
	}
	if serviceAccount.Labels[dpuservicev1alpha1.DPUServiceCredentialRequestManagedByLabelKey] != dpuservicev1alpha1.DPUServiceCredentialRequestManagedByLabelValue {
		return "", "requesting ServiceAccount is not managed by a DPUServiceCredentialRequest", nil
	}

	requestName := serviceAccount.Labels[dpuservicev1alpha1.CredentialRequestNameLabelKey]
	requestNamespace := serviceAccount.Labels[dpuservicev1alpha1.CredentialRequestNamespaceLabelKey]
	if requestName == "" || requestNamespace == "" {
		return "", "requesting ServiceAccount has no DPUServiceCredentialRequest reference", nil
	}
	if saNamespace != requestNamespace {
		return "", "DPU Agent ServiceAccount and DPUServiceCredentialRequest are in different namespaces", nil
	}

	credentialRequest := &dpuservicev1alpha1.DPUServiceCredentialRequest{}
	if err := r.Client.Get(ctx, client.ObjectKey{Namespace: requestNamespace, Name: requestName}, credentialRequest); err != nil {
		if apierrors.IsNotFound(err) {
			return "", fmt.Sprintf("DPUServiceCredentialRequest %s/%s no longer exists", requestNamespace, requestName), nil
		}
		return "", "", fmt.Errorf("getting DPUServiceCredentialRequest %s/%s: %w", requestNamespace, requestName, err)
	}
	if credentialRequest.Spec.TargetCluster != nil {
		return "", "DPUServiceCredentialRequest targets a different cluster", nil
	}
	if credentialRequest.Labels[common.DPUAgentCredentialPurposeLabel] != common.DPUAgentCredentialPurpose {
		return "", "DPUServiceCredentialRequest is not for DPU Agent bootstrap", nil
	}
	if credentialRequest.Spec.Type != dpuservicev1alpha1.SecretTypeKubeconfig {
		return "", "DPUServiceCredentialRequest does not provide a kubeconfig", nil
	}
	if credentialRequest.Spec.ServiceAccount.Name != saName || credentialRequest.Spec.ServiceAccount.GetNamespace() != saNamespace {
		return "", "DPUServiceCredentialRequest names a different ServiceAccount", nil
	}
	if credentialRequest.Spec.Secret.Name == "" || credentialRequest.Spec.Secret.GetNamespace() != credentialRequest.Namespace {
		return "", "DPUServiceCredentialRequest Secret is not in the request namespace", nil
	}
	if !hasReadyCondition(credentialRequest) {
		return "", "DPUServiceCredentialRequest is not Ready", nil
	}

	dpuOwner, ok := dpuOwnerReference(credentialRequest)
	if !ok {
		return "", "DPUServiceCredentialRequest has no controlling DPU owner reference", nil
	}
	if dpuOwner.Name != dpuName {
		return "", fmt.Sprintf("CSR identity %q does not match DPU owner %q", dpuName, dpuOwner.Name), nil
	}

	dpu := &unstructured.Unstructured{}
	dpu.SetGroupVersionKind(dpuprovisioningv1alpha1.GroupVersion.WithKind("DPU"))
	if err := reader.Get(ctx, client.ObjectKey{Namespace: credentialRequest.Namespace, Name: dpuOwner.Name}, dpu); err != nil {
		if apierrors.IsNotFound(err) {
			return "", fmt.Sprintf("DPU %s/%s no longer exists", credentialRequest.Namespace, dpuOwner.Name), nil
		}
		return "", "", fmt.Errorf("getting DPU %s/%s: %w", credentialRequest.Namespace, dpuOwner.Name, err)
	}
	if dpu.GetUID() == "" || dpuOwner.UID != dpu.GetUID() {
		return "", "DPU owner reference UID does not match the current DPU", nil
	}
	bootstrapMode, err := common.DPUDeploymentCredentialMode(ctx, reader, dpu.GetLabels())
	if err != nil {
		return "", "", err
	}
	if bootstrapMode != common.DPUAgentCredentialModeDCR {
		return "", "DPU is not configured for DPUServiceCredentialRequest bootstrap", nil
	}
	if !dpu.GetDeletionTimestamp().IsZero() || !credentialRequest.DeletionTimestamp.IsZero() || !serviceAccount.DeletionTimestamp.IsZero() {
		return "", "DPU bootstrap identity is being deleted", nil
	}

	return dpu.GetName(), "", nil
}

func parseDPUAgentCSR(csr *certificatesv1.CertificateSigningRequest) (*x509.CertificateRequest, string) {
	if csr.Spec.SignerName != certificatesv1.KubeAPIServerClientSignerName {
		return nil, "unsupported signer"
	}
	if !validDPUAgentCSRUsages(csr.Spec.Usages) {
		return nil, "DPU Agent CSR must request client authentication and only supported client-certificate usages"
	}

	block, rest := pem.Decode(csr.Spec.Request)
	if block == nil || block.Type != "CERTIFICATE REQUEST" || len(bytes.TrimSpace(rest)) != 0 {
		return nil, "invalid CSR PEM payload"
	}
	request, err := x509.ParseCertificateRequest(block.Bytes)
	if err != nil {
		return nil, fmt.Sprintf("parsing CSR: %v", err)
	}
	if err := request.CheckSignature(); err != nil {
		return nil, fmt.Sprintf("invalid CSR signature: %v", err)
	}
	if !strings.HasPrefix(request.Subject.CommonName, dpuAgentCSRCommonNamePrefix) || len(request.Subject.CommonName) == len(dpuAgentCSRCommonNamePrefix) {
		return nil, fmt.Sprintf("common name %q must have the form da-<DPU name>", request.Subject.CommonName)
	}
	if len(request.Subject.Organization) != 1 || request.Subject.Organization[0] != dpuAgentCSROrganization {
		return nil, fmt.Sprintf("organization must be %q", dpuAgentCSROrganization)
	}
	return request, ""
}

func splitServiceAccountUsername(username string) (namespace, name string, ok bool) {
	const prefix = "system:serviceaccount:"
	if !strings.HasPrefix(username, prefix) {
		return "", "", false
	}
	parts := strings.Split(strings.TrimPrefix(username, prefix), ":")
	if len(parts) != 2 || parts[0] == "" || parts[1] == "" {
		return "", "", false
	}
	return parts[0], parts[1], true
}

func validDPUAgentCSRUsages(usages []certificatesv1.KeyUsage) bool {
	if len(usages) == 0 {
		return false
	}

	hasClientAuth := false
	seen := make(map[certificatesv1.KeyUsage]struct{}, len(usages))
	for _, usage := range usages {
		if _, duplicate := seen[usage]; duplicate {
			return false
		}
		seen[usage] = struct{}{}

		switch usage {
		case certificatesv1.UsageClientAuth:
			hasClientAuth = true
		case certificatesv1.UsageDigitalSignature, certificatesv1.UsageKeyEncipherment:
		default:
			return false
		}
	}
	return hasClientAuth
}

func hasReadyCondition(request *dpuservicev1alpha1.DPUServiceCredentialRequest) bool {
	for _, condition := range request.Status.Conditions {
		if condition.Type == "Ready" && condition.Status == metav1.ConditionTrue {
			return true
		}
	}
	return false
}

// DPU Agent DCRs must be created per DPU and have that DPU as their controller
// owner. A shared service DCR has no such ownership edge and cannot be used to
// establish which DPU a requesting ServiceAccount represents.
func dpuOwnerReference(request *dpuservicev1alpha1.DPUServiceCredentialRequest) (metav1.OwnerReference, bool) {
	for _, owner := range request.OwnerReferences {
		if owner.APIVersion == dpuprovisioningv1alpha1.GroupVersion.String() && owner.Kind == "DPU" &&
			owner.Name != "" && owner.UID != "" && owner.Controller != nil && *owner.Controller {
			return owner, true
		}
	}
	return metav1.OwnerReference{}, false
}
