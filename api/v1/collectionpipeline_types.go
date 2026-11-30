package v1

import (
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

type S3Config struct {
	Bucket    string                      `json:"bucket"`
	Region    string                      `json:"region"`
	Endpoint  string                      `json:"endpoint,omitempty"`
	SecretRef corev1.LocalObjectReference `json:"secretRef"`
}

type BundleOutput struct {
	PVC      string    `json:"pvc,omitempty"`
	Filename string    `json:"filename,omitempty"`
	S3       *S3Config `json:"s3,omitempty"`
}

type CosignSigningConfig struct {
	// Static key-based signing (legacy)
	KeySecretRef      *corev1.LocalObjectReference `json:"keySecretRef,omitempty"`
	PasswordSecretRef *corev1.LocalObjectReference `json:"passwordSecretRef,omitempty"`

	// Keyless signing with Fulcio
	Keyless *KeylessSigningConfig `json:"keyless,omitempty"`
}

type KeylessSigningConfig struct {
	// Fulcio URL for certificate issuance
	FulcioURL string `json:"fulcioURL"`

	// Rekor URL for transparency log
	RekorURL string `json:"rekorURL"`

	// TUF URL for root of trust distribution
	// +optional
	TUFURL string `json:"tufURL,omitempty"`

	// OIDC issuer URL
	OIDCIssuer string `json:"oidcIssuer"`

	// OIDC client credentials
	OIDCClientID     string                       `json:"oidcClientID"`
	OIDCClientSecret *corev1.LocalObjectReference `json:"oidcClientSecret,omitempty"`
}

type CollectionPipelineSpec struct {
	ImageSetConfig string `json:"imageSetConfig"`
	// Architectures lists the CPU architectures to include in the ImageSetConfiguration.
	// Defaults to ["amd64"] when unset, matching the OSUS graph's concrete-arch indexing.
	// +optional
	Architectures []string             `json:"architectures,omitempty"`
	TriggerType   TriggerType          `json:"triggerType,omitempty"`
	Incremental   bool                 `json:"incremental,omitempty"`
	BaseVersion   string               `json:"baseVersion,omitempty"`
	Signing       *CosignSigningConfig `json:"signing,omitempty"`
	// Timeout for the collection pipeline. Defaults to 12 hours if not specified.
	// +optional
	Timeout *metav1.Duration `json:"timeout,omitempty"`
	// ParentPipeline is the name of a parent CollectionPipeline to inherit cache from.
	// When set, this pipeline will reuse the parent's working PVC for incremental collection.
	// +optional
	ParentPipeline string `json:"parentPipeline,omitempty"`
	// StorageSize is the size of the working PVC for collection storage. Defaults to 100Gi.
	// +optional
	StorageSize *resource.Quantity `json:"storageSize,omitempty"`
	// StorageClass is the storage class for the working PVC. Defaults to cluster default if not specified.
	// +optional
	StorageClass *string `json:"storageClass,omitempty"`
	// ImageTimeout sets the per-image deadline passed to oc-mirror via --image-timeout.
	// When set, overrides the platform-level mirror-request-timeout derived from
	// NetworkPerformance. Use this to give slow or large images more time to mirror.
	// +optional
	ImageTimeout *metav1.Duration `json:"imageTimeout,omitempty"`
}

type CollectionPhase string

const (
	CollectionPhasePending    CollectionPhase = "Pending"
	CollectionPhaseCollecting CollectionPhase = "Collecting"
	CollectionPhaseComplete   CollectionPhase = "Complete"
	CollectionPhaseFailed     CollectionPhase = "Failed"
)

type CollectionPipelineStatus struct {
	Conditions     []metav1.Condition `json:"conditions,omitempty"`
	Phase          string             `json:"phase,omitempty"`
	Version        string             `json:"version,omitempty"`
	PipelineRunRef string             `json:"pipelineRunRef,omitempty"`
	ConfigMapRef   string             `json:"configMapRef,omitempty"`
	StartTime      *metav1.Time       `json:"startTime,omitempty"`
	CompletionTime *metav1.Time       `json:"completionTime,omitempty"`
	BundleURL      string             `json:"bundleUrl,omitempty"`
	SignatureURL   string             `json:"signatureUrl,omitempty"`
	SbomUrl        string             `json:"sbomUrl,omitempty"`
	// WorkingPVCName is the name of the PVC used for working storage during collection.
	// This is the PVC that contains oc-mirror's cache.
	// +optional
	WorkingPVCName string `json:"workingPvcName,omitempty"`
	// ParentPipelineVersion is the version of the parent pipeline at the time this pipeline started.
	// Populated from parent's status.version when this pipeline begins.
	// +optional
	ParentPipelineVersion string `json:"parentPipelineVersion,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:path=collectionpipelines,shortName=cp

type CollectionPipeline struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   CollectionPipelineSpec   `json:"spec,omitempty"`
	Status CollectionPipelineStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

type CollectionPipelineList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []CollectionPipeline `json:"items"`
}

func init() {
	SchemeBuilder.Register(&CollectionPipeline{}, &CollectionPipelineList{})
}
