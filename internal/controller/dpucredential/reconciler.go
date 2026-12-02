// +kubebuilder:rbac:groups=provisioning.dpu.nvidia.com,resources=dpus,verbs=get;list;watch;patch;update
// +kubebuilder:rbac:groups=provisioning.dpu.nvidia.com,resources=dpus/finalizers,verbs=update
// +kubebuilder:rbac:groups=svc.dpu.nvidia.com,resources=dpudeployments,verbs=get;list;watch
// +kubebuilder:rbac:groups=svc.dpu.nvidia.com,resources=dpuservicecredentialrequests,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=provisioning.dpu.hcp.io,resources=dpfhcpprovisioners,verbs=get;list;watch
// +kubebuilder:rbac:groups=rbac.authorization.k8s.io,resources=clusterroles,resourceNames=dpf-provisioning-dpu-agent-csr-creator,verbs=get;bind
// +kubebuilder:rbac:groups=rbac.authorization.k8s.io,resources=clusterrolebindings,verbs=get;list;watch;create;update;patch;delete
package dpucredential

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net"
	"strconv"
	"time"

	dpuservicev1alpha1 "github.com/nvidia/doca-platform/api/dpuservice/v1alpha1"
	dpuprovisioningv1alpha1 "github.com/nvidia/doca-platform/api/provisioning/v1alpha1"
	provisioningv1alpha1 "github.com/rh-ecosystem-edge/dpf-hcp-provisioner-operator/api/v1alpha1"
	"github.com/rh-ecosystem-edge/dpf-hcp-provisioner-operator/internal/common"

	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

const (
	dpuAgentCredentialFinalizer = "provisioning.dpu.hcp.io/dpu-agent-credential-cleanup"
	dpuAgentCSRClusterRole      = "dpf-provisioning-dpu-agent-csr-creator"
	dpuAgentCredentialPrefix    = "dpu-agent-bootstrap-"
	dpuAgentBindingPrefix       = "dpu-agent-csr-"
	dpuAgentCredentialDuration  = 4 * time.Hour
)

// CredentialReconciler creates one DPUServiceCredentialRequest per DPU managed
// by a DPFHCPProvisioner, binds its ServiceAccount to the CSR-creator role, and
// labels the DCR so DPF can resolve it through the DPU owner reference.
type CredentialReconciler struct {
	client.Client
	Scheme *runtime.Scheme
}

func (r *CredentialReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		Named("dpu-agent-credential").
		For(&dpuprovisioningv1alpha1.DPU{}).
		Owns(&dpuservicev1alpha1.DPUServiceCredentialRequest{}).
		Watches(
			&provisioningv1alpha1.DPFHCPProvisioner{},
			handler.EnqueueRequestsFromMapFunc(r.provisionerToDPUs),
			builder.WithPredicates(predicate.Funcs{
				CreateFunc: func(e event.CreateEvent) bool { return true },
				UpdateFunc: func(e event.UpdateEvent) bool {
					oldObj, oldOK := e.ObjectOld.(*provisioningv1alpha1.DPFHCPProvisioner)
					newObj, newOK := e.ObjectNew.(*provisioningv1alpha1.DPFHCPProvisioner)
					return oldOK && newOK && oldObj.Generation != newObj.Generation
				},
				DeleteFunc:  func(e event.DeleteEvent) bool { return true },
				GenericFunc: func(e event.GenericEvent) bool { return false },
			}),
		).
		Complete(r)
}

func (r *CredentialReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	dpu := &dpuprovisioningv1alpha1.DPU{}
	if err := r.Get(ctx, req.NamespacedName, dpu); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}

	provisioner, err := r.findProvisioner(ctx, dpu)
	if err != nil {
		return ctrl.Result{}, err
	}
	isSpiffe := dpu.Status.IdentityMode != nil && *dpu.Status.IdentityMode == dpuprovisioningv1alpha1.IdentityModeSpiffe
	if !dpu.DeletionTimestamp.IsZero() || provisioner == nil || isSpiffe {
		return ctrl.Result{}, r.cleanup(ctx, dpu)
	}
	credentialMode, err := common.DPUDeploymentCredentialMode(ctx, r.Client, dpu.Labels)
	if err != nil {
		return ctrl.Result{}, err
	}
	if credentialMode != common.DPUAgentCredentialModeDCR {
		return ctrl.Result{}, r.cleanup(ctx, dpu)
	}

	if !controllerutil.ContainsFinalizer(dpu, dpuAgentCredentialFinalizer) {
		base := dpu.DeepCopy()
		controllerutil.AddFinalizer(dpu, dpuAgentCredentialFinalizer)
		if err := r.Patch(ctx, dpu, client.MergeFrom(base)); err != nil {
			return ctrl.Result{}, fmt.Errorf("adding DPU Agent credential finalizer to DPU %s/%s: %w", dpu.Namespace, dpu.Name, err)
		}
		return ctrl.Result{Requeue: true}, nil
	}

	requestName := credentialRequestName(dpu)
	apiServerAddress, err := r.dpuAgentAPIServerAddress(ctx)
	if err != nil {
		return ctrl.Result{}, err
	}
	if err := r.ensureCredentialRequest(ctx, dpu, requestName, apiServerAddress); err != nil {
		return ctrl.Result{}, err
	}
	if err := r.ensureCSRClusterRoleBinding(ctx, dpu, requestName); err != nil {
		return ctrl.Result{}, err
	}
	return ctrl.Result{}, nil
}

func (r *CredentialReconciler) findProvisioner(ctx context.Context, dpu *dpuprovisioningv1alpha1.DPU) (*provisioningv1alpha1.DPFHCPProvisioner, error) {
	deploymentName := dpu.Labels[dpuservicev1alpha1.ParentDPUDeploymentNameLabel]
	if deploymentName == "" {
		return nil, nil
	}

	provisioners := &provisioningv1alpha1.DPFHCPProvisionerList{}
	if err := r.List(ctx, provisioners); err != nil {
		return nil, fmt.Errorf("listing DPFHCPProvisioners for DPU %s/%s: %w", dpu.Namespace, dpu.Name, err)
	}
	var match *provisioningv1alpha1.DPFHCPProvisioner
	for i := range provisioners.Items {
		candidate := &provisioners.Items[i]
		ref := candidate.Spec.DPUDeploymentRef
		if ref == nil || deploymentLabelValue(ref.Namespace, ref.Name) != deploymentName || ref.Namespace != dpu.Namespace {
			continue
		}
		if match != nil {
			return nil, fmt.Errorf("multiple DPFHCPProvisioners reference DPUDeployment %s/%s", ref.Namespace, ref.Name)
		}
		match = candidate
	}
	return match, nil
}

func (r *CredentialReconciler) provisionerToDPUs(ctx context.Context, obj client.Object) []reconcile.Request {
	provisioner, ok := obj.(*provisioningv1alpha1.DPFHCPProvisioner)
	if !ok || provisioner.Spec.DPUDeploymentRef == nil {
		return nil
	}
	dpuList := &dpuprovisioningv1alpha1.DPUList{}
	if err := r.List(ctx, dpuList,
		client.InNamespace(provisioner.Spec.DPUDeploymentRef.Namespace),
		client.MatchingLabels{dpuservicev1alpha1.ParentDPUDeploymentNameLabel: deploymentLabelValue(provisioner.Spec.DPUDeploymentRef.Namespace, provisioner.Spec.DPUDeploymentRef.Name)},
	); err != nil {
		log.FromContext(ctx).Error(err, "listing DPUs for DPFHCPProvisioner", "name", provisioner.Name)
		return nil
	}
	requests := make([]reconcile.Request, 0, len(dpuList.Items))
	for i := range dpuList.Items {
		requests = append(requests, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(&dpuList.Items[i])})
	}
	return requests
}

func (r *CredentialReconciler) dpuAgentAPIServerAddress(ctx context.Context) (string, error) {
	config, err := common.GetSingletonDPFOperatorConfig(ctx, r.Client)
	if err != nil {
		return "", fmt.Errorf("getting DPFOperatorConfig for DPU Agent DCR server: %w", err)
	}
	overrides := config.Spec.Overrides
	if overrides == nil || overrides.KubernetesAPIServerVIP == nil || overrides.KubernetesAPIServerPort == nil {
		return "", fmt.Errorf("KubernetesAPIServerVIP and KubernetesAPIServerPort must be set in DPFOperatorConfig for DPU Agent DCR bootstrap")
	}
	return "https://" + net.JoinHostPort(*overrides.KubernetesAPIServerVIP, strconv.Itoa(*overrides.KubernetesAPIServerPort)), nil
}

func (r *CredentialReconciler) ensureCredentialRequest(ctx context.Context, dpu *dpuprovisioningv1alpha1.DPU, name, apiServerAddress string) error {
	request := &dpuservicev1alpha1.DPUServiceCredentialRequest{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: dpu.Namespace}}
	_, err := controllerutil.CreateOrPatch(ctx, r.Client, request, func() error {
		if request.Labels == nil {
			request.Labels = make(map[string]string)
		}
		request.Labels[common.DPUAgentCredentialPurposeLabel] = common.DPUAgentCredentialPurpose
		request.Spec = dpuservicev1alpha1.DPUServiceCredentialRequestSpec{
			ServiceAccount: dpuservicev1alpha1.NamespacedName{Name: name, Namespace: ptr.To(dpu.Namespace)},
			Duration:       &metav1.Duration{Duration: dpuAgentCredentialDuration},
			Server:         apiServerAddress,
			Type:           dpuservicev1alpha1.SecretTypeKubeconfig,
			Secret:         dpuservicev1alpha1.NamespacedName{Name: name, Namespace: ptr.To(dpu.Namespace)},
		}
		return controllerutil.SetControllerReference(dpu, request, r.Scheme)
	})
	if err != nil {
		return fmt.Errorf("ensuring DPUServiceCredentialRequest %s/%s for DPU %s: %w", dpu.Namespace, name, dpu.Name, err)
	}
	return nil
}

func (r *CredentialReconciler) ensureCSRClusterRoleBinding(ctx context.Context, dpu *dpuprovisioningv1alpha1.DPU, serviceAccountName string) error {
	role := &rbacv1.ClusterRole{}
	if err := r.Get(ctx, client.ObjectKey{Name: dpuAgentCSRClusterRole}, role); err != nil {
		return fmt.Errorf("getting DPU Agent CSR ClusterRole %q: %w", dpuAgentCSRClusterRole, err)
	}
	name := bindingName(dpu)
	binding := &rbacv1.ClusterRoleBinding{ObjectMeta: metav1.ObjectMeta{Name: name}}
	_, err := controllerutil.CreateOrPatch(ctx, r.Client, binding, func() error {
		binding.Labels = map[string]string{
			"provisioning.dpu.hcp.io/component":     "dpu-agent-bootstrap",
			"provisioning.dpu.hcp.io/dpu-name":      dpu.Name,
			"provisioning.dpu.hcp.io/dpu-namespace": dpu.Namespace,
		}
		binding.RoleRef = rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: dpuAgentCSRClusterRole}
		binding.Subjects = []rbacv1.Subject{{Kind: rbacv1.ServiceAccountKind, Name: serviceAccountName, Namespace: dpu.Namespace}}
		return nil
	})
	if err != nil {
		return fmt.Errorf("ensuring ClusterRoleBinding %q for DPU %s/%s: %w", name, dpu.Namespace, dpu.Name, err)
	}
	return nil
}

func (r *CredentialReconciler) cleanup(ctx context.Context, dpu *dpuprovisioningv1alpha1.DPU) error {
	if !controllerutil.ContainsFinalizer(dpu, dpuAgentCredentialFinalizer) {
		return nil
	}
	name := credentialRequestName(dpu)
	binding := &rbacv1.ClusterRoleBinding{ObjectMeta: metav1.ObjectMeta{Name: bindingName(dpu)}}
	if err := r.Delete(ctx, binding); client.IgnoreNotFound(err) != nil {
		return fmt.Errorf("deleting DPU Agent CSR ClusterRoleBinding for DPU %s/%s: %w", dpu.Namespace, dpu.Name, err)
	}
	request := &dpuservicev1alpha1.DPUServiceCredentialRequest{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: dpu.Namespace}}
	if err := r.Delete(ctx, request); client.IgnoreNotFound(err) != nil {
		return fmt.Errorf("deleting DPUServiceCredentialRequest %s/%s: %w", dpu.Namespace, name, err)
	}

	base := dpu.DeepCopy()
	controllerutil.RemoveFinalizer(dpu, dpuAgentCredentialFinalizer)
	if err := r.Patch(ctx, dpu, client.MergeFrom(base)); err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("removing DPU Agent credential finalizer from DPU %s/%s: %w", dpu.Namespace, dpu.Name, err)
	}
	return nil
}

func credentialRequestName(dpu *dpuprovisioningv1alpha1.DPU) string {
	return dpuAgentCredentialPrefix + stableSuffix(dpu.Namespace, dpu.Name)
}

func bindingName(dpu *dpuprovisioningv1alpha1.DPU) string {
	return dpuAgentBindingPrefix + stableSuffix(dpu.Namespace, dpu.Name)
}

func stableSuffix(namespace, name string) string {
	sum := sha256.Sum256([]byte(namespace + "/" + name))
	return hex.EncodeToString(sum[:])[:12]
}

func deploymentLabelValue(namespace, name string) string {
	return namespace + "_" + name
}

var _ reconcile.Reconciler = (*CredentialReconciler)(nil)
