package v1

import (
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// +kubebuilder:validation:Enum=connected;airgapped
type PlatformMode string

const (
	PlatformModeConnected PlatformMode = "connected"
	PlatformModeAirgapped PlatformMode = "airgapped"
)

// +kubebuilder:validation:Enum=scheduled;manual;event
type TriggerType string

const (
	TriggerTypeScheduled TriggerType = "scheduled"
	TriggerTypeManual    TriggerType = "manual"
	TriggerTypeEvent     TriggerType = "event"
)

type ArtifactStorageConfig struct {
	// Kubernetes StorageClass to use for artifact PVCs
	// +optional
	StorageClass string `json:"storageClass,omitempty"`
	// Storage size for collection artifacts (e.g. '200Gi')
	// +kubebuilder:default="200Gi"
	Size string `json:"size"`
}

type ConnectedConfig struct {
	// Cron schedule for automated content collection (e.g. '0 2 * * 0' for weekly Sunday 2am). Required only when triggerTypes includes 'scheduled'.
	// +optional
	CollectionSchedule string `json:"collectionSchedule,omitempty"`
	// Target mirror registry URL (auto-configured when managed Quay is enabled)
	// +optional
	MirrorRegistry string `json:"mirrorRegistry,omitempty"`
	// Storage configuration for collection artifacts
	ArtifactStorage ArtifactStorageConfig `json:"artifactStorage"`
	// Collection trigger types: scheduled (cron), manual (on-demand), event (webhook)
	// +optional
	TriggerTypes []TriggerType `json:"triggerTypes,omitempty"`
	// OLM operator subscriptions managed by this platform
	// +optional
	Operators *OperatorConfig `json:"operators,omitempty"`
	// Red Hat Trusted Artifact Signer configuration for supply chain security
	// +optional
	RHTAS *RHTASInstallerConfig `json:"rhtas,omitempty"`
	// Red Hat Trusted Profile Analyzer configuration for SBOM analysis
	// +optional
	RHTPA *RHTPAInstallerConfig `json:"rhtpa,omitempty"`
	// Quay registry configuration for intermediate image storage
	// +optional
	Quay *QuayInstallerConfig `json:"quay,omitempty"`
	// cert-manager issuer reference for automatic TLS certificate provisioning (used by managed Keycloak)
	// +optional
	CertIssuer *CertIssuerReference `json:"certIssuer,omitempty"`
	// RHCOS image collection for ACM host inventory in airgapped environments
	// +optional
	RHCOSCollection *RHCOSCollectionConfig `json:"rhcosCollection,omitempty"`
	// Custom catalog image for mirroring the mirror-operator itself (defaults to community-operator-index).
	// Set to a dev catalog image (e.g. "quay.io/mathianasj/mirror-operator-catalog:latest") to test pre-release code.
	// Auto-populated by the controller from the operator's own Subscription when a custom catalog is detected.
	// +optional
	MirrorOperatorCatalog string `json:"mirrorOperatorCatalog,omitempty"`
	// OLM channel the mirror-operator was installed from.
	// Auto-populated by the controller from the operator's own Subscription.
	// +optional
	MirrorOperatorChannel string `json:"mirrorOperatorChannel,omitempty"`
}

// RHCOSCollectionConfig controls downloading RHCOS boot images and packaging them into a server container image
type RHCOSCollectionConfig struct {
	// Enable RHCOS image download and server image build in the collection pipeline
	// +kubebuilder:default=true
	// +optional
	Enabled bool `json:"enabled,omitempty"`
	// Base image for the RHCOS server container (nginx serving RHCOS files)
	// +kubebuilder:default="registry.access.redhat.com/ubi9/nginx-122:latest"
	// +optional
	ServerBaseImage string `json:"serverBaseImage,omitempty"`
}

type OLMSubscriptionConfig struct {
	// Set to true to skip installation of this operator
	// +optional
	Disabled bool `json:"disabled,omitempty"`
	// OLM subscription channel
	// +optional
	Channel string `json:"channel,omitempty"`
	// OLM install plan approval strategy
	// +kubebuilder:validation:Enum=Automatic;Manual
	// +kubebuilder:default="Automatic"
	// +optional
	ApprovalStrategy string `json:"approvalStrategy,omitempty"`
	// OLM catalog source name
	// +optional
	CatalogSource string `json:"catalogSource,omitempty"`
	// OLM catalog source namespace
	// +optional
	CatalogSourceNS string `json:"catalogSourceNamespace,omitempty"`
	// Starting CSV version for the subscription
	// +optional
	StartingCSV string `json:"startingCSV,omitempty"`
}

type OperatorConfig struct {
	// OpenShift Pipelines operator subscription (provides Tekton)
	// +optional
	OpenShiftPipelines *OLMSubscriptionConfig `json:"openshiftPipelines,omitempty"`
	// Red Hat Build of Keycloak operator subscription
	// +optional
	Keycloak *OLMSubscriptionConfig `json:"keycloak,omitempty"`
	// Red Hat Trusted Artifact Signer operator subscription
	// +optional
	RHTAS *OLMSubscriptionConfig `json:"rhtas,omitempty"`
	// Red Hat Trusted Profile Analyzer operator subscription
	// +optional
	RHTPA *OLMSubscriptionConfig `json:"rhtpa,omitempty"`
	// Quay operator subscription for managed registry
	// +optional
	QuayOperator *OLMSubscriptionConfig `json:"quayOperator,omitempty"`
	// OpenShift Update Service (OSUS/Cincinnati) operator subscription
	// +optional
	OSUS *OLMSubscriptionConfig `json:"osus,omitempty"`
}

type RHTASInstallerConfig struct {
	// OIDC configuration for Trusted Artifact Signer authentication
	// +optional
	OIDC *RHTASOIDCConfig `json:"oidc,omitempty"`
	// External database configuration for RHTAS
	// +optional
	Database *RHTASDatabaseConfig `json:"database,omitempty"`
	// Reference to a Secret containing trusted root keys for signature verification
	// +optional
	TrustedRootKeys *corev1.LocalObjectReference `json:"trustedRootKeys,omitempty"`
}

type RHTASOIDCConfig struct {
	// OIDC issuer URL
	// +optional
	Issuer string `json:"issuer,omitempty"`
	// OIDC client ID
	// +optional
	ClientID string `json:"clientId,omitempty"`
	// OIDC client secret
	// +optional
	ClientSecret string `json:"clientSecret,omitempty"`
	// OIDC identity claim type
	// +optional
	Type string `json:"type,omitempty"`
	// Managed Keycloak instance for OIDC (auto-provisions Keycloak)
	// +optional
	Managed *ManagedKeycloakConfig `json:"managed,omitempty"`
}

type ManagedKeycloakConfig struct {
	// Enable managed Keycloak deployment
	// +optional
	Enabled bool `json:"enabled,omitempty"`
	// Keycloak realm name
	// +optional
	Realm string `json:"realm,omitempty"`
	// Keycloak admin username
	// +optional
	AdminUser string `json:"adminUser,omitempty"`
	// Keycloak admin password
	// +optional
	AdminPassword string `json:"adminPassword,omitempty"`
	// Reference to a pre-existing TLS secret for Keycloak
	// +optional
	TLSSecret *corev1.LocalObjectReference `json:"tlsSecret,omitempty"`
}

type CertIssuerReference struct {
	// Name of the cert-manager Issuer or ClusterIssuer
	Name string `json:"name"`
	// Kind of the cert-manager issuer resource
	// +kubebuilder:validation:Enum=ClusterIssuer;Issuer
	// +kubebuilder:default="ClusterIssuer"
	// +optional
	Kind string `json:"kind,omitempty"`
}

type RHTASDatabaseConfig struct {
	// Database hostname
	Host string `json:"host"`
	// Database name
	Name string `json:"name"`
	// Database port
	// +kubebuilder:validation:Minimum=1
	// +optional
	Port int32 `json:"port,omitempty"`
	// Database username
	// +optional
	Username string `json:"username,omitempty"`
	// Database password
	// +optional
	Password string `json:"password,omitempty"`
}

type RHTPAInstallerConfig struct {
	// Storage configuration for Trusted Profile Analyzer
	// +optional
	Storage *RHTPAStorageConfig `json:"storage,omitempty"`
	// External database configuration for RHTPA
	// +optional
	Database *RHTPADatabaseConfig `json:"database,omitempty"`
	// OIDC configuration for RHTPA authentication
	// +optional
	OIDC *RHTPAOIDCConfig `json:"oidc,omitempty"`
	// Size of the managed PostgreSQL PVC (ignored when external Database is set)
	// +kubebuilder:default="50Gi"
	// +optional
	DatabaseStorageSize string `json:"databaseStorageSize,omitempty"`
	// Maximum size the managed PostgreSQL PVC can auto-expand to when usage exceeds 80%
	// +kubebuilder:default="200Gi"
	// +optional
	DatabaseMaxStorageSize string `json:"databaseMaxStorageSize,omitempty"`
	// Importer sources to enable (redhat-csaf is always enabled)
	// +optional
	Importers *RHTPAImportersConfig `json:"importers,omitempty"`
}

type RHTPAImportersConfig struct {
	// Enable Red Hat SBOM importer
	// +optional
	RedHatSBOMs bool `json:"redhatSBOMs,omitempty"`
	// Enable CVE importer
	// +optional
	CVE bool `json:"cve,omitempty"`
	// Enable OSV GitHub importer
	// +optional
	OSVGitHub bool `json:"osvGitHub,omitempty"`
}

type QuayInstallerConfig struct {
	// Deploy and manage a Quay registry instance
	// +optional
	Managed *ManagedQuayConfig `json:"managed,omitempty"`
	// External Quay URL if not using a managed instance
	// +optional
	ExternalURL string `json:"externalURL,omitempty"`
}

type ManagedQuayConfig struct {
	// Enable managed Quay deployment
	// +optional
	// +kubebuilder:default=true
	Enabled bool `json:"enabled,omitempty"`
	// Quay organization name for mirrored content
	// +kubebuilder:default="mirror"
	// +optional
	OrganizationName string `json:"organizationName,omitempty"`
	// Storage configuration for Quay registry
	// +optional
	Storage *QuayStorageConfig `json:"storage,omitempty"`
	// External database configuration for Quay
	// +optional
	Database *QuayDatabaseConfig `json:"database,omitempty"`
	// Quay admin username
	// +optional
	AdminUser string `json:"adminUser,omitempty"`
	// Quay admin password
	// +optional
	AdminPassword string `json:"adminPassword,omitempty"`
	// Clair vulnerability scanner configuration
	// +optional
	Clair *ClairConfig `json:"clair,omitempty"`
	// Number of replicas for Quay, Clair, and Mirror components.
	// If unset, auto-detects Single Node OpenShift and defaults to 1.
	// +optional
	// +kubebuilder:validation:Minimum=1
	Replicas *int32 `json:"replicas,omitempty"`
	// Override the Quay component image by setting RELATED_IMAGE_COMPONENT_QUAY
	// on the Quay operator Subscription. Useful in airgapped environments where
	// a specific Quay image must be used instead of the bundle default.
	// +optional
	ComponentQuayImage string `json:"componentQuayImage,omitempty"`
}

type ClairConfig struct {
	// Configure Clair to use only Red Hat VEX data for vulnerability scanning
	// +optional
	UseRedHatVEXOnly bool `json:"useRedHatVEXOnly,omitempty"`
}

type QuayStorageConfig struct {
	// Storage backend: filesystem (PVC) or s3 (ODF BucketClaim)
	// +kubebuilder:validation:Enum=filesystem;s3
	// +kubebuilder:default="s3"
	Type string `json:"type"`
	// Storage size (for filesystem type)
	// +optional
	Size string `json:"size,omitempty"`
	// Kubernetes StorageClass (for filesystem type)
	// +optional
	StorageClass string `json:"storageClass,omitempty"`
	// S3 bucket name (auto-provisioned via ODF BucketClaim if not set)
	// +optional
	S3Bucket string `json:"s3Bucket,omitempty"`
	// S3 access key (auto-provisioned via ODF BucketClaim if not set)
	// +optional
	S3AccessKey string `json:"s3AccessKey,omitempty"`
	// S3 secret key (auto-provisioned via ODF BucketClaim if not set)
	// +optional
	S3SecretKey string `json:"s3SecretKey,omitempty"`
	// S3 endpoint URL (auto-provisioned via ODF BucketClaim if not set)
	// +optional
	S3Endpoint string `json:"s3Endpoint,omitempty"`
}

type QuayDatabaseConfig struct {
	// Database hostname
	Host string `json:"host"`
	// Database name
	Name string `json:"name"`
	// Database port
	// +kubebuilder:validation:Minimum=1
	// +optional
	Port int32 `json:"port,omitempty"`
	// Database username
	// +optional
	Username string `json:"username,omitempty"`
	// Database password
	// +optional
	Password string `json:"password,omitempty"`
}

type RHTPAStorageConfig struct {
	// Storage backend: local (PVC) or s3 (ODF BucketClaim)
	// +kubebuilder:validation:Enum=local;s3
	// +kubebuilder:default="s3"
	Type string `json:"type"`
	// Storage size (for local type)
	// +optional
	Size string `json:"size,omitempty"`
	// S3 access key (auto-provisioned via ODF BucketClaim if not set)
	// +optional
	AccessKey string `json:"accessKey,omitempty"`
	// S3 secret key (auto-provisioned via ODF BucketClaim if not set)
	// +optional
	SecretKey string `json:"secretKey,omitempty"`
	// S3 bucket name (auto-provisioned via ODF BucketClaim if not set)
	// +optional
	Bucket string `json:"bucket,omitempty"`
	// S3 region
	// +optional
	Region string `json:"region,omitempty"`
}

type RHTPADatabaseConfig struct {
	// Database hostname
	Host string `json:"host"`
	// Database name
	Name string `json:"name"`
	// Database username
	Username string `json:"username"`
	// Database password
	Password string `json:"password"`
}

type RHTPAOIDCConfig struct {
	// OIDC issuer URL for RHTPA authentication
	// +optional
	Issuer string `json:"issuer,omitempty"`
	// OIDC client ID
	// +optional
	ClientID string `json:"clientId,omitempty"`
	// OIDC client secret
	// +optional
	ClientSecret string `json:"clientSecret,omitempty"`
}

type MirrorRegistryConfig struct {
	// Storage path for registry data on each node (e.g. dedicated disk mount)
	// +kubebuilder:default="/opt/quay"
	// +optional
	DataPath string `json:"dataPath,omitempty"`
	// Quay HTTPS service port
	// +kubebuilder:default=8443
	// +kubebuilder:validation:Minimum=1
	// +optional
	Port int32 `json:"port,omitempty"`
	// Quay container image (must be pre-pushed to the bastion registry)
	// +optional
	QuayImage string `json:"quayImage,omitempty"`
	// Redis container image (must be pre-pushed to the bastion registry)
	// +optional
	RedisImage string `json:"redisImage,omitempty"`
	// Pause (infra) container image for the podman pod
	// +optional
	PauseImage string `json:"pauseImage,omitempty"`
	// Reference to a Secret containing registry credentials for pulling mirror-registry images on nodes
	// +optional
	ImagePullSecret *corev1.LocalObjectReference `json:"imagePullSecret,omitempty"`
}

type AirgappedQuayConfig struct {
	// Deploy and manage a Quay registry on the airgapped cluster
	// +optional
	// +kubebuilder:default=true
	Enabled bool `json:"enabled,omitempty"`
	// Quay organization name for mirrored content
	// +kubebuilder:default="mirror"
	// +optional
	OrganizationName string `json:"organizationName,omitempty"`
	// Storage configuration for airgapped Quay (filesystem-backed)
	// +optional
	Storage *AirgappedQuayStorageConfig `json:"storage,omitempty"`
	// Quay admin username
	// +optional
	AdminUser string `json:"adminUser,omitempty"`
	// Quay admin password
	// +optional
	AdminPassword string `json:"adminPassword,omitempty"`
	// Clair vulnerability scanner configuration
	// +optional
	Clair *ClairConfig `json:"clair,omitempty"`
	// Number of replicas for Quay, Clair, and Mirror components.
	// If unset, auto-detects Single Node OpenShift and defaults to 1.
	// +optional
	// +kubebuilder:validation:Minimum=1
	Replicas *int32 `json:"replicas,omitempty"`
	// Override the Quay component image by setting RELATED_IMAGE_COMPONENT_QUAY
	// on the Quay operator Subscription. Useful in airgapped environments where
	// a specific Quay image must be used instead of the bundle default.
	// +optional
	ComponentQuayImage string `json:"componentQuayImage,omitempty"`
}

type AirgappedQuayStorageConfig struct {
	// Storage size for the Quay registry PVC
	// +kubebuilder:default="500Gi"
	// +optional
	Size string `json:"size,omitempty"`
	// Kubernetes StorageClass for the Quay registry PVC
	// +optional
	StorageClass string `json:"storageClass,omitempty"`
}

type AirgappedACMConfig struct {
	// Enable ACM operator installation and MultiClusterHub creation
	// +optional
	Enabled bool `json:"enabled,omitempty"`
	// OLM subscription overrides for ACM in the airgapped catalog
	// +optional
	Subscription *OLMSubscriptionConfig `json:"subscription,omitempty"`
	// MultiClusterHub configuration
	// +optional
	MultiClusterHub *MultiClusterHubConfig `json:"multiClusterHub,omitempty"`
	// Host inventory configuration for assisted installer bare-metal provisioning
	// +optional
	HostInventory *HostInventoryConfig `json:"hostInventory,omitempty"`
}

// HostInventoryConfig configures ACM's assisted installer for bare-metal provisioning in disconnected environments
type HostInventoryConfig struct {
	// Enable host inventory and assisted installer support
	// +optional
	Enabled bool `json:"enabled,omitempty"`
	// Override the full RHCOS server container image reference (e.g. "my-registry:8443/rhcos-server:4.21")
	// When set, this is used instead of constructing the image from mirrorRegistry + version
	// +optional
	RHCOSImage string `json:"rhcosImage,omitempty"`
	// OCP versions to configure for host inventory (RHCOS boot images will be served for each)
	// +optional
	Versions []HostInventoryVersion `json:"versions,omitempty"`
	// Storage size for AgentServiceConfig databaseStorage PVC
	// +kubebuilder:default="200Gi"
	// +optional
	DatabaseStorageSize string `json:"databaseStorageSize,omitempty"`
	// Storage size for AgentServiceConfig filesystemStorage PVC
	// +kubebuilder:default="200Gi"
	// +optional
	FilesystemStorageSize string `json:"filesystemStorageSize,omitempty"`
	// Storage size for AgentServiceConfig imageStorage PVC
	// +kubebuilder:default="100Gi"
	// +optional
	ImageStorageSize string `json:"imageStorageSize,omitempty"`
	// Kubernetes StorageClass for AgentServiceConfig PVCs
	// +optional
	StorageClass string `json:"storageClass,omitempty"`
	// InfraEnv configuration for discovery ISO generation
	// +optional
	InfraEnv *InfraEnvConfig `json:"infraEnv,omitempty"`
	// ACM infrastructure provider credential configuration
	// +optional
	Credential *CredentialConfig `json:"credential,omitempty"`
}

// InfraEnvConfig configures the InfraEnv resource for assisted installer discovery
type InfraEnvConfig struct {
	// Enable InfraEnv creation
	// +optional
	// +kubebuilder:default=true
	Enabled bool `json:"enabled,omitempty"`
	// Namespace where the InfraEnv will be created
	// +kubebuilder:default="mirror-operator-system"
	// +optional
	Namespace string `json:"namespace,omitempty"`
	// Network configuration type
	// +kubebuilder:validation:Enum=dhcp;static
	// +kubebuilder:default="dhcp"
	// +optional
	NetworkType string `json:"networkType,omitempty"`
	// NMStateConfig label selector for static networking (only used when networkType=static)
	// +optional
	NMStateConfigLabels map[string]string `json:"nmStateConfigLabels,omitempty"`
	// SSH public key for agent debugging (if empty, reads from cluster MachineConfig)
	// +optional
	SSHAuthorizedKey string `json:"sshAuthorizedKey,omitempty"`
	// Additional NTP sources for cluster hosts
	// +optional
	AdditionalNTPSources []string `json:"additionalNTPSources,omitempty"`
	// CPU architecture for discovery image
	// +kubebuilder:default="x86_64"
	// +optional
	CpuArchitecture string `json:"cpuArchitecture,omitempty"`
	// Discovery image type
	// +kubebuilder:validation:Enum=full-iso;minimal-iso
	// +kubebuilder:default="full-iso"
	// +optional
	ImageType string `json:"imageType,omitempty"`
}

// CredentialConfig configures the ACM infrastructure provider credential for host inventory
type CredentialConfig struct {
	// Enable creation of the ACM infrastructure provider credential
	// +optional
	// +kubebuilder:default=true
	Enabled bool `json:"enabled,omitempty"`
	// Name of the credential Secret
	// +kubebuilder:default="mirror-operator-credential"
	// +optional
	Name string `json:"name,omitempty"`
	// Namespace where the credential Secret will be created
	// +kubebuilder:default="multicluster-engine"
	// +optional
	Namespace string `json:"namespace,omitempty"`
	// Base domain for cluster deployments
	// +optional
	BaseDomain string `json:"baseDomain,omitempty"`
}

// HostInventoryVersion represents an OCP version for which RHCOS boot images are served
type HostInventoryVersion struct {
	// OpenShift version (e.g., "4.18.12")
	OpenshiftVersion string `json:"openshiftVersion"`
	// CPU architecture
	// +kubebuilder:default="x86_64"
	// +optional
	CpuArchitecture string `json:"cpuArchitecture,omitempty"`
}

type MultiClusterHubConfig struct {
	// Reference to the image pull secret for the mirror registry
	// If empty, uses the platform's airgapped registry credentials
	// +optional
	ImagePullSecret *corev1.LocalObjectReference `json:"imagePullSecret,omitempty"`
	// Custom CA bundle ConfigMap name for the mirror registry TLS
	// +optional
	CustomCAConfigMap string `json:"customCAConfigMap,omitempty"`
	// Disable default self-management of the hub cluster
	// +optional
	DisableHubSelfManagement bool `json:"disableHubSelfManagement,omitempty"`
}

type AirgappedConfig struct {
	// Whether this cluster serves as the management hub
	// +optional
	ManagementCluster bool `json:"managementCluster,omitempty"`
	// Target mirror registry URL for imported content
	// +optional
	MirrorRegistry string `json:"mirrorRegistry,omitempty"`
	// Enable cluster bootstrapping from mirrored content
	// +optional
	BootstrapEnabled bool `json:"bootstrapEnabled,omitempty"`
	// Filesystem path for physical media import (e.g. /mnt/physical-media)
	// +optional
	ImportPath string `json:"importPath,omitempty"`
	// Cron schedule for scanning importPath for new bundles (e.g. '*/15 * * * *')
	// +kubebuilder:default="*/30 * * * *"
	// +optional
	ImportScanSchedule string `json:"importScanSchedule,omitempty"`
	// Reference to a Secret containing registry pull/push credentials
	// +optional
	RegistryCredentials *corev1.LocalObjectReference `json:"registryCredentials,omitempty"`
	// Quay registry configuration for the airgapped cluster
	// +optional
	Quay *AirgappedQuayConfig `json:"quay,omitempty"`
	// Red Hat Advanced Cluster Management configuration for airgapped multi-cluster management
	// +optional
	ACM *AirgappedACMConfig `json:"acm,omitempty"`
	// Red Hat Trusted Artifact Signer configuration for airgapped signature verification
	// +optional
	RHTAS *AirgappedRHTASConfig `json:"rhtas,omitempty"`
	// Mirror registry deployment configuration (for operator-managed registry)
	// +optional
	MirrorRegistryConfig *MirrorRegistryConfig `json:"mirrorRegistryConfig,omitempty"`
	// Default ImageSetConfiguration YAML for auto-imported bundles
	// +optional
	DefaultImageSetConfig string `json:"defaultImageSetConfig,omitempty"`
	// Cosign public key secret for verifying bundle signatures during auto-import
	// +optional
	VerifyPublicKey *corev1.LocalObjectReference `json:"verifyPublicKey,omitempty"`
	// GraphDataImage overrides the auto-constructed Cincinnati graph-data image in the UpdateService CR.
	// Set this to the intermediate registry path (e.g. <connectedQuay>/openshift/graph-image:latest)
	// so that the cluster IDMS rewrites the pull to the active mirror registry transparently.
	// +optional
	GraphDataImage string `json:"graphDataImage,omitempty"`
}

type AirgappedRHTASConfig struct {
	// Reference to a Secret containing trusted root keys for airgapped signature verification
	// +optional
	TrustedRootKeys *corev1.LocalObjectReference `json:"trustedRootKeys,omitempty"`
}

type TLSConfig struct {
	// Route TLS termination type
	// +kubebuilder:validation:Enum=edge;passthrough;reencrypt
	// +kubebuilder:default="edge"
	// +optional
	Termination string `json:"termination,omitempty"`
}

type RouteConfig struct {
	// Custom hostname for the OpenShift Route
	// +optional
	Host string `json:"host,omitempty"`
	// TLS configuration for the Route
	// +optional
	TLS *TLSConfig `json:"tls,omitempty"`
}

type AirgapArchitectConfig struct {
	// Deploy the Airgap Architect web UI
	// +optional
	Enabled bool `json:"enabled,omitempty"`
	// Container image for the Architect frontend
	// +optional
	FrontendImage string `json:"frontendImage,omitempty"`
	// Container image for the Architect backend API
	// +optional
	BackendImage string `json:"backendImage,omitempty"`
	// OpenShift console plugin configuration for integrated UI
	// +optional
	ConsolePlugin *ConsolePluginConfig `json:"consolePlugin,omitempty"`
	// Number of replicas for the Architect deployment
	// +kubebuilder:default=1
	// +kubebuilder:validation:Minimum=1
	// +optional
	Replicas int32 `json:"replicas,omitempty"`
	// OpenShift Route configuration for external access
	// +optional
	Route *RouteConfig `json:"route,omitempty"`
	// Reference to a Secret containing pull credentials for Architect images
	// +optional
	PullSecret *corev1.LocalObjectReference `json:"pullSecret,omitempty"`
	// Reference to a Secret containing a GitHub token for release lookups
	// +optional
	GitHubTokenSecret *corev1.LocalObjectReference `json:"githubTokenSecret,omitempty"`
}

type ConsolePluginConfig struct {
	// Enable the OpenShift console plugin for integrated management UI
	// +optional
	Enabled bool `json:"enabled,omitempty"`
	// Container image for the console plugin
	// +optional
	Image string `json:"image,omitempty"`
}

type GitOpsConfig struct {
	// Enable GitOps integration for declarative management
	// +optional
	Enabled bool `json:"enabled,omitempty"`
	// Git repository URL for storing platform configuration
	// +optional
	RepositoryURL string `json:"repositoryURL,omitempty"`
	// Git branch to use
	// +optional
	Branch string `json:"branch,omitempty"`
	// Path within the repository for platform configuration
	// +optional
	Path string `json:"path,omitempty"`
	// Reference to a Secret containing git credentials
	// +optional
	Credentials *corev1.LocalObjectReference `json:"credentials,omitempty"`
}

// MirrorTuningConfig controls oc-mirror performance tuning parameters.
// When AutoTune is enabled the operator periodically measures network throughput
// to upstream registries and computes recommended values. User-specified fields
// always override the auto-tuned recommendations.
type MirrorTuningConfig struct {
	// Enable automatic performance-based tuning. When true, the operator periodically
	// tests network throughput and adjusts tuning values accordingly.
	// +kubebuilder:default=true
	// +optional
	AutoTune bool `json:"autoTune,omitempty"`
	// Maximum number of parallel image pulls per registry.
	// When autoTune is enabled and this field is unset, the operator calculates
	// an optimal value based on measured network throughput.
	// +optional
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=20
	MaxPerRegistry *int32 `json:"maxPerRegistry,omitempty"`
	// Number of retry attempts for failed mirror operations.
	// When autoTune is enabled and this field is unset, the operator sets this
	// based on observed network reliability.
	// +optional
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=10
	Retries *int32 `json:"retries,omitempty"`
	// Timeout for individual registry requests (e.g. "5m", "10m").
	// When autoTune is enabled and this field is unset, the operator calculates
	// a timeout based on measured throughput for typical image layer sizes.
	// +optional
	RequestTimeout *metav1.Duration `json:"requestTimeout,omitempty"`
}

// DisconnectedPlatformSpec defines the desired state of DisconnectedPlatform
type DisconnectedPlatformSpec struct {
	// Platform operating mode: connected (internet access) or airgapped (disconnected)
	// +kubebuilder:validation:Enum=connected;airgapped
	Mode PlatformMode `json:"mode"`
	// Connected mode configuration for content collection and mirroring
	// +optional
	Connected *ConnectedConfig `json:"connected,omitempty"`
	// Airgapped mode configuration for importing and serving mirrored content
	// +optional
	Airgapped *AirgappedConfig `json:"airgapped,omitempty"`
	// Airgap Architect web UI configuration
	// +optional
	Architect *AirgapArchitectConfig `json:"architect,omitempty"`
	// GitOps integration configuration
	// +optional
	GitOps *GitOpsConfig `json:"gitOps,omitempty"`
	// oc-mirror performance tuning parameters for collection and import pipelines
	// +optional
	MirrorTuning *MirrorTuningConfig `json:"mirrorTuning,omitempty"`
}

type CollectionInfo struct {
	// Collection version identifier
	Version string `json:"version"`
	// Timestamp of the collection
	Timestamp metav1.Time `json:"timestamp"`
	// Total size of collected artifacts
	Size string `json:"size"`
	// Collection status
	Status string `json:"status"`
}

type ImportInfo struct {
	// Import version identifier
	Version string `json:"version"`
	// Timestamp of the import
	Timestamp metav1.Time `json:"timestamp"`
	// Import status
	Status string `json:"status"`
}

type ComponentStatus struct {
	// Component name
	Name string `json:"name"`
	// Component health status
	Status string `json:"status"`
	// Kubernetes resource kind (e.g. Deployment, Service, Subscription)
	// +optional
	Kind string `json:"kind,omitempty"`
	// API group of the resource (e.g. apps, operators.coreos.com)
	// +optional
	APIGroup string `json:"apiGroup,omitempty"`
	// Namespace of the managed resource
	// +optional
	Namespace string `json:"namespace,omitempty"`
	// Component URL (if externally accessible)
	// +optional
	URL string `json:"url,omitempty"`
	// Last health check timestamp
	// +optional
	LastCheck *metav1.Time `json:"lastCheck,omitempty"`
}

type PlatformPhase string

const (
	PlatformPhaseReady      PlatformPhase = "Ready"
	PlatformPhaseCollecting PlatformPhase = "Collecting"
	PlatformPhaseImporting  PlatformPhase = "Importing"
	PlatformPhaseError      PlatformPhase = "Error"
)

// NetworkPerformanceStatus reports the results of network performance testing
// and the effective tuning values in use for oc-mirror operations
type NetworkPerformanceStatus struct {
	// Measured download throughput in bytes per second
	// +optional
	ThroughputBytesPerSec int64 `json:"throughputBytesPerSec,omitempty"`
	// Human-readable throughput (e.g. "12.5 MB/s")
	// +optional
	ThroughputHuman string `json:"throughputHuman,omitempty"`
	// Timestamp of the last performance test
	// +optional
	LastTestTime *metav1.Time `json:"lastTestTime,omitempty"`
	// Target endpoint that was tested
	// +optional
	TestEndpoint string `json:"testEndpoint,omitempty"`
	// Recommended maxPerRegistry based on performance testing
	// +optional
	RecommendedMaxPerRegistry int32 `json:"recommendedMaxPerRegistry,omitempty"`
	// Recommended retries based on performance testing
	// +optional
	RecommendedRetries int32 `json:"recommendedRetries,omitempty"`
	// Recommended request timeout based on performance testing
	// +optional
	RecommendedRequestTimeout *metav1.Duration `json:"recommendedRequestTimeout,omitempty"`
	// Effective maxPerRegistry in use (resolved from user overrides and auto-tune)
	// +optional
	EffectiveMaxPerRegistry int32 `json:"effectiveMaxPerRegistry,omitempty"`
	// Effective retries in use
	// +optional
	EffectiveRetries int32 `json:"effectiveRetries,omitempty"`
	// Effective request timeout in use
	// +optional
	EffectiveRequestTimeout *metav1.Duration `json:"effectiveRequestTimeout,omitempty"`
}

type DisconnectedPlatformStatus struct {
	// Current phase of the platform lifecycle
	// +optional
	Phase PlatformPhase `json:"phase,omitempty"`
	// Standard Kubernetes conditions
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
	// Most recent collection information
	// +optional
	LastCollection *CollectionInfo `json:"lastCollection,omitempty"`
	// History of past collections
	// +optional
	CollectionHistory []CollectionInfo `json:"collectionHistory,omitempty"`
	// Most recent import information
	// +optional
	LastImport *ImportInfo `json:"lastImport,omitempty"`
	// History of past imports
	// +optional
	ImportHistory []ImportInfo `json:"importHistory,omitempty"`
	// Status of managed components
	// +optional
	Components []ComponentStatus `json:"components,omitempty"`
	// RHTAS root key information for signature verification
	// +optional
	RHTASRootKeys *RHTASRootKeysInfo `json:"rhtasRootKeys,omitempty"`
	// Network performance test results and effective oc-mirror tuning values
	// +optional
	NetworkPerformance *NetworkPerformanceStatus `json:"networkPerformance,omitempty"`
}

type RHTASRootKeysInfo struct {
	// ConfigMap containing the root keys
	ConfigMap string `json:"configMap"`
	// Hash of the Fulcio root certificate
	FulcioRootHash string `json:"fulcioRootHash"`
	// Hash of the Rekor signing key
	RekorKeyHash string `json:"rekorKeyHash"`
	// Timestamp of last root key update
	LastUpdated metav1.Time `json:"lastUpdated"`
	// TUF repository URL for root key distribution
	// +optional
	TUFRepositoryURL string `json:"tufRepositoryUrl,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:path=disconnectedplatforms,shortName=dp,scope=Cluster

// DisconnectedPlatform is the top-level orchestrator for managing disconnected OpenShift environments
type DisconnectedPlatform struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   DisconnectedPlatformSpec   `json:"spec,omitempty"`
	Status DisconnectedPlatformStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

// DisconnectedPlatformList contains a list of DisconnectedPlatform
type DisconnectedPlatformList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []DisconnectedPlatform `json:"items"`
}

func init() {
	SchemeBuilder.Register(&DisconnectedPlatform{}, &DisconnectedPlatformList{})
}
