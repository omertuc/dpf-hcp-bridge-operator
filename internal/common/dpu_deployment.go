package common

import (
	"context"
	"fmt"
	"strings"

	dpuservicev1alpha1 "github.com/nvidia/doca-platform/api/dpuservice/v1alpha1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// DPUDeploymentCredentialMode reads the credential mode from the DPUDeployment
// label DPF propagates from its DPUSet onto each DPU. An empty mode means the
// deployment uses the default bootstrap-token mode.
func DPUDeploymentCredentialMode(ctx context.Context, reader client.Reader, dpuLabels map[string]string) (string, error) {
	parent := dpuLabels[dpuservicev1alpha1.ParentDPUDeploymentNameLabel]
	if parent == "" {
		return "", nil
	}

	namespace, name, ok := strings.Cut(parent, "_")
	if !ok || namespace == "" || name == "" {
		return "", fmt.Errorf("invalid DPUDeployment label value %q", parent)
	}

	deployment := &unstructured.Unstructured{}
	deployment.SetGroupVersionKind(dpuservicev1alpha1.GroupVersion.WithKind("DPUDeployment"))
	if err := reader.Get(ctx, types.NamespacedName{Namespace: namespace, Name: name}, deployment); err != nil {
		return "", fmt.Errorf("getting DPUDeployment %s/%s from DPU label: %w", namespace, name, err)
	}

	mode, found, err := unstructured.NestedString(deployment.Object, "spec", "dpus", "dpuAgentBootstrapCredentialMode")
	if err != nil {
		return "", fmt.Errorf("reading DPUAgentBootstrapCredentialMode from DPUDeployment %s/%s: %w", namespace, name, err)
	}
	if !found {
		return "", nil
	}
	return mode, nil
}
