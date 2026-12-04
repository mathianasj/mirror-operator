package controller

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"reflect"
	"strconv"
	"strings"
	"time"

	"github.com/go-logr/logr"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/remotecommand"
	"k8s.io/client-go/util/workqueue"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/yaml"

	mirrorv1 "github.com/mathianasj/mirror-operator/api/v1"
	"github.com/mathianasj/mirror-operator/config/scripts"
	"github.com/mathianasj/mirror-operator/internal/controller/pipelines"
)

const (
	platformFinalizer     = "mirror.mathianasj.github.com/platform-finalizer"
	architectNamespace    = "mirror-operator-system"
	defaultPullSecretName = "pull-secret"
	defaultPullSecretNS   = "openshift-config"
	pullSecretVolumeName  = "pull-secret"
	pullSecretMountPath   = "/opt/app-root/src/.openshift"
	pullSecretKey         = ".dockerconfigjson"
	clusterCABundleName   = "cluster-ca-bundle"
	clusterCABundleKey    = "ca-bundle.crt"
	clusterCAMountPath    = "/etc/pki/ca-trust/custom"
	clusterCAFilePath     = clusterCAMountPath + "/" + clusterCABundleKey
	clusterCAVolumeName   = "cluster-ca-bundle"
	serviceCAConfigMap    = "config-service-cabundle"
	serviceCAKey          = "service-ca.crt"
	combinedCABundleName  = "combined-ca-bundle"
)

var (
	subscriptionGVK = schema.GroupVersionKind{
		Group:   "operators.coreos.com",
		Version: "v1alpha1",
		Kind:    "Subscription",
	}
	operatorGroupGVK = schema.GroupVersionKind{
		Group:   "operators.coreos.com",
		Version: "v1",
		Kind:    "OperatorGroup",
	}
	csvGVK = schema.GroupVersionKind{
		Group:   "operators.coreos.com",
		Version: "v1alpha1",
		Kind:    "ClusterServiceVersion",
	}
	securesignGVK = schema.GroupVersionKind{
		Group:   "rhtas.redhat.com",
		Version: "v1alpha1",
		Kind:    "Securesign",
	}
	keycloakGVK = schema.GroupVersionKind{
		Group:   "k8s.keycloak.org",
		Version: "v2alpha1",
		Kind:    "Keycloak",
	}
	keycloakRealmGVK = schema.GroupVersionKind{
		Group:   "k8s.keycloak.org",
		Version: "v2alpha1",
		Kind:    "KeycloakRealmImport",
	}
	certificateGVK = schema.GroupVersionKind{
		Group:   "cert-manager.io",
		Version: "v1",
		Kind:    "Certificate",
	}
	issuerGVK = schema.GroupVersionKind{
		Group:   "cert-manager.io",
		Version: "v1",
		Kind:    "Issuer",
	}
	clusterIssuerGVK = schema.GroupVersionKind{
		Group:   "cert-manager.io",
		Version: "v1",
		Kind:    "ClusterIssuer",
	}
)

type DisconnectedPlatformReconciler struct {
	client.Client
	Scheme                             *runtime.Scheme
	MirrorImage                        string
	ArchitectFrontendImage             string
	ArchitectBackendImage              string
	ArchitectConsolePluginImage        string
	ArchitectConsolePluginBackendImage string
	SkopeoImage                        string
	UBI9Image                          string
	UBI9MinimalImage                   string
	ClientSet                          kubernetes.Interface
	RESTConfig                         *rest.Config
	TektonAvailable                    bool
}

// +kubebuilder:rbac:groups=mirror.mirror.mathianasj.github.com,resources=disconnectedplatforms,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=mirror.mirror.mathianasj.github.com,resources=disconnectedplatforms/status,verbs=get;list;watch;update;patch
// +kubebuilder:rbac:groups=mirror.mirror.mathianasj.github.com,resources=disconnectedplatforms/finalizers,verbs=update
// +kubebuilder:rbac:groups=mirror.mirror.mathianasj.github.com,resources=collectionpipelines,verbs=get;list;watch
// +kubebuilder:rbac:groups=mirror.mirror.mathianasj.github.com,resources=collectionpipelines/status,verbs=get;list;watch
// +kubebuilder:rbac:groups=mirror.mirror.mathianasj.github.com,resources=mirrorimports,verbs=get;list;watch
// +kubebuilder:rbac:groups=mirror.mirror.mathianasj.github.com,resources=mirrorimports/status,verbs=get;list;watch
// +kubebuilder:rbac:groups=mirror.mirror.mathianasj.github.com,resources=clusterbootstraps,verbs=get;list;watch
// +kubebuilder:rbac:groups=operators.coreos.com,resources=subscriptions,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=operators.coreos.com,resources=operatorgroups,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=operators.coreos.com,resources=clusterserviceversions,verbs=get;list;watch
// +kubebuilder:rbac:groups=packages.operators.coreos.com,resources=packagemanifests,verbs=get;list;watch
// +kubebuilder:rbac:groups=rhtpa.io,resources=trustedprofileanalyzers,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=rhtas.redhat.com,resources=securesigns,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=rhtas.redhat.com,resources=tufs,verbs=get;list;watch
// +kubebuilder:rbac:groups=k8s.keycloak.org,resources=keycloaks,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=k8s.keycloak.org,resources=keycloakrealmimports,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=cert-manager.io,resources=certificates,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=cert-manager.io,resources=issuers,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=cert-manager.io,resources=clusterissuers,verbs=get;list;watch
// +kubebuilder:rbac:groups=apps,resources=deployments,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=core,resources=services,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=core,resources=pods,verbs=get;list;watch;create;delete
// +kubebuilder:rbac:groups=core,resources=pods/exec,verbs=create
// +kubebuilder:rbac:groups=core,resources=secrets,verbs=get;list;watch;create;update;delete
// +kubebuilder:rbac:groups=core,resources=configmaps,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=core,resources=serviceaccounts,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=rbac.authorization.k8s.io,resources=roles,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=rbac.authorization.k8s.io,resources=rolebindings,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=rbac.authorization.k8s.io,resources=clusterroles,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=rbac.authorization.k8s.io,resources=clusterrolebindings,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=route.openshift.io,resources=routes,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=route.openshift.io,resources=routes/custom-host,verbs=create;update;patch
// +kubebuilder:rbac:groups=console.openshift.io,resources=consoleplugins,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=operator.openshift.io,resources=consoles,verbs=get;list;watch;update;patch
// +kubebuilder:rbac:groups=operator.openshift.io,resources=ingresscontrollers,verbs=get;list;watch;update;patch
// +kubebuilder:rbac:groups=config.openshift.io,resources=ingresses,verbs=get;list;watch
// +kubebuilder:rbac:groups=config.openshift.io,resources=infrastructures,verbs=get;list;watch
// +kubebuilder:rbac:groups=networking.k8s.io,resources=ingresses,verbs=get;list;watch
// +kubebuilder:rbac:groups=objectbucket.io,resources=objectbucketclaims,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=tekton.dev,resources=pipelines,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=tekton.dev,resources=taskruns,verbs=get;list;watch
// +kubebuilder:rbac:groups=tekton.dev,resources=taskruns/status,verbs=get
// +kubebuilder:rbac:groups=quay.redhat.com,resources=quayregistries,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=core,resources=namespaces,verbs=get;list;watch;create
// +kubebuilder:rbac:groups=core,resources=persistentvolumeclaims,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=apps,resources=statefulsets,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=oauth.openshift.io,resources=oauthclients,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=rhtas.redhat.com,resources=securesigns/status,verbs=get;list;watch
// +kubebuilder:rbac:groups=updateservice.operator.openshift.io,resources=updateservices,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=batch,resources=cronjobs,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups="",resources=persistentvolumes,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=operator.open-cluster-management.io,resources=multiclusterhubs,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=operator.open-cluster-management.io,resources=multiclusterhubs/status,verbs=get;list;watch
// +kubebuilder:rbac:groups=metal3.io,resources=provisionings,verbs=get;list;watch;create;update;patch
// +kubebuilder:rbac:groups=agent-install.openshift.io,resources=agentserviceconfigs,verbs=get;list;watch;create;update;patch
// +kubebuilder:rbac:groups=agent-install.openshift.io,resources=infraenvs,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=config.openshift.io,resources=proxies,verbs=get;list;watch
// +kubebuilder:rbac:groups=config.openshift.io,resources=clusterversions,verbs=get;list;watch
// +kubebuilder:rbac:groups=core,resources=nodes,verbs=get;list;watch
// +kubebuilder:rbac:groups=machineconfiguration.openshift.io,resources=machineconfigs,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=config.openshift.io,resources=imagedigestmirrorsets,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=config.openshift.io,resources=imagetagmirrorsets,verbs=get;list;watch
// +kubebuilder:rbac:groups=config.openshift.io,resources=clusterimagepolicies,verbs=get;list;watch
// +kubebuilder:rbac:groups=config.openshift.io,resources=images,verbs=get;update;patch
// +kubebuilder:rbac:groups=hive.openshift.io,resources=clusterimagesets,verbs=get;list;watch;create;update;patch;delete

func (r *DisconnectedPlatformReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	platform := &mirrorv1.DisconnectedPlatform{}
	if err := r.Get(ctx, req.NamespacedName, platform); err != nil {
		if apierrors.IsNotFound(err) {
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, err
	}

	if !platform.ObjectMeta.DeletionTimestamp.IsZero() {
		return r.cleanup(ctx, platform)
	}

	if !containsString(platform.GetFinalizers(), platformFinalizer) {
		platform.SetFinalizers(append(platform.GetFinalizers(), platformFinalizer))
		return ctrl.Result{}, r.Update(ctx, platform)
	}
	originalStatus := platform.Status.DeepCopy()

	if platform.Status.Phase == "" {
		platform.Status.Phase = mirrorv1.PlatformPhaseReady
	}

	platform.Status.Phase = mirrorv1.PlatformPhaseReady
	platform.Status.Components = nil

	if platform.Spec.Mode == mirrorv1.PlatformModeConnected {
		if err := r.reconcileSubscriptions(ctx, platform); err != nil {
			log.FromContext(ctx).Error(err, "failed to reconcile OLM subscriptions")
			platform.Status.Phase = mirrorv1.PlatformPhaseError
			return ctrl.Result{}, r.Status().Update(ctx, platform)
		}
	}

	// Ensure the cluster CA bundle ConfigMap exists with the OpenShift inject label
	if err := r.ensureClusterCABundle(ctx); err != nil {
		log.FromContext(ctx).Error(err, "failed to ensure cluster CA bundle ConfigMap")
	}

	if err := r.ensureOwnSubscriptionConfig(ctx); err != nil {
		log.FromContext(ctx).Error(err, "failed to ensure own subscription config")
	}

	if err := r.ensureCombinedCABundle(ctx); err != nil {
		log.FromContext(ctx).V(1).Info("combined CA bundle not yet available", "error", err)
	}

	// Reconcile Airgap Architect UI early so it's not blocked by downstream components
	if err := r.reconcileArchitect(ctx, platform); err != nil {
		log.FromContext(ctx).Error(err, "failed to reconcile airgap-architect")
		platform.Status.Phase = mirrorv1.PlatformPhaseError
		r.setErrorCondition(platform, "ArchitectReconcileFailed", err.Error())
		return ctrl.Result{}, r.Status().Update(ctx, platform)
	}

	keycloakReady := false
	signingImages := false
	for _, c := range platform.Status.Components {
		if c.Name == "rhbk-operator" && c.Status == "Succeeded" {
			keycloakReady = true
		}
		if c.Name == "trusted-artifact-signer" && c.Status == "Succeeded" {
			signingImages = true
		}
	}
	if keycloakReady {
		if err := r.reconcileManagedKeycloak(ctx, platform); err != nil {
			log.FromContext(ctx).Error(err, "failed to reconcile managed Keycloak")
			platform.Status.Phase = mirrorv1.PlatformPhaseError
			r.setErrorCondition(platform, "ManagedKeycloakFailed", err.Error())
			return ctrl.Result{RequeueAfter: 30 * time.Second}, r.Status().Update(ctx, platform)
		}
		platform.Status.Components = append(platform.Status.Components,
			mirrorv1.ComponentStatus{Name: "keycloak", Status: "Running",
				Kind: "Keycloak", APIGroup: "k8s.keycloak.org", Namespace: architectNamespace},
			mirrorv1.ComponentStatus{Name: "keycloak-postgresql", Status: "Running",
				Kind: "StatefulSet", APIGroup: "apps", Namespace: architectNamespace},
		)
		// Check if Keycloak instance is actually ready
		if err := r.checkKeycloakHealth(ctx, platform); err != nil {
			log.FromContext(ctx).Error(err, "Keycloak instance not healthy")
			platform.Status.Phase = mirrorv1.PlatformPhaseError
			r.setErrorCondition(platform, "KeycloakNotHealthy", err.Error())
			return ctrl.Result{RequeueAfter: 30 * time.Second}, r.Status().Update(ctx, platform)
		}
	}
	// Track whether any operations failed due to missing CRDs so we can requeue
	crdMissing := false

	if signingImages {
		if err := r.reconcileRHTASConfig(ctx, platform); err != nil {
			log.FromContext(ctx).Error(err, "failed to reconcile RHTAS config")
		} else {
			platform.Status.Components = append(platform.Status.Components,
				mirrorv1.ComponentStatus{Name: "securesign", Status: "Running",
					Kind: "Securesign", APIGroup: "rhtas.redhat.com", Namespace: architectNamespace},
			)
		}
		if err := r.extractRHTASRootKeys(ctx, platform); err != nil {
			log.FromContext(ctx).Error(err, "failed to extract RHTAS root keys")
		}
		if err := r.configureCollectionPipelineSigning(ctx, platform); err != nil {
			log.FromContext(ctx).Error(err, "failed to configure collection pipeline signing, requeuing")
			return ctrl.Result{RequeueAfter: 30 * time.Second}, r.Status().Update(ctx, platform)
		}

		// Perform inline RHTAS health checks and self-healing
		if err := r.performRHTASHealthChecks(ctx, platform); err != nil {
			log.FromContext(ctx).Error(err, "RHTAS health check failed")
			r.updateDegradedCondition(ctx, platform, "RHTASHealthCheckFailed", err.Error())
		} else {
			r.clearDegradedCondition(ctx, platform, "RHTASHealthCheckFailed")
		}

		// Read Securesign health status from RHTASHealthCheck controller
		if err := r.updateStatusFromSecuresignHealth(ctx, platform); err != nil {
			log.FromContext(ctx).Error(err, "failed to read Securesign health status")
		}
	}
	// Reconcile RHTPA if configured (regardless of current status to ensure Keycloak clients exist)
	if platform.Spec.Connected != nil && platform.Spec.Connected.RHTPA != nil {
		if err := r.reconcileRHTPAConfig(ctx, platform); err != nil {
			if isCRDNotFoundError(err) {
				crdMissing = true
			}
			log.FromContext(ctx).Error(err, "failed to reconcile RHTPA config")
		} else {
			platform.Status.Components = append(platform.Status.Components,
				mirrorv1.ComponentStatus{Name: "trusted-profile-analyzer", Status: "Running",
					Kind: "TrustedProfileAnalyzer", APIGroup: "rhtpa.io", Namespace: architectNamespace},
				mirrorv1.ComponentStatus{Name: "rhtpa-postgresql", Status: "Running",
					Kind: "StatefulSet", APIGroup: "apps", Namespace: architectNamespace},
			)
		}
	}

	// Reconcile airgapped mode (operator subscriptions, Quay, import scanner, credentials, OSUS)
	airgappedRequeue := false
	if platform.Spec.Mode == mirrorv1.PlatformModeAirgapped && platform.Spec.Airgapped != nil {
		if requeue, err := r.reconcileAirgappedSubscriptions(ctx, platform); err != nil {
			log.FromContext(ctx).Error(err, "failed to reconcile airgapped OLM subscriptions")
			airgappedRequeue = true
		} else if requeue {
			airgappedRequeue = true
		}
		if requeue, err := r.reconcileAirgapped(ctx, platform); err != nil {
			log.FromContext(ctx).Error(err, "failed to reconcile airgapped mode")
			airgappedRequeue = true
		} else if requeue {
			airgappedRequeue = true
		}
	}

	// Reconcile Quay for intermediate registry (only in connected mode)
	if platform.Spec.Mode == mirrorv1.PlatformModeConnected && platform.Spec.Connected != nil {
		if err := r.reconcileQuayConfig(ctx, platform); err != nil {
			if isCRDNotFoundError(err) {
				crdMissing = true
			}
			log.FromContext(ctx).Error(err, "failed to reconcile Quay config")
		} else if platform.Spec.Connected.Quay != nil && platform.Spec.Connected.Quay.Managed != nil && platform.Spec.Connected.Quay.Managed.Enabled {
			platform.Status.Components = append(platform.Status.Components,
				mirrorv1.ComponentStatus{Name: "quay-registry", Status: "Running",
					Kind: "QuayRegistry", APIGroup: "quay.redhat.com", Namespace: architectNamespace},
			)
		}
		// Ensure AWS CLB idle timeout is sufficient for large blob uploads
		if err := r.ensureAWSLoadBalancerTimeout(ctx); err != nil {
			log.FromContext(ctx).Error(err, "failed to ensure AWS load balancer timeout")
		}

		// Ensure Quay credentials are in pull-secret for managed Quay
		if platform.Spec.Connected.Quay != nil && platform.Spec.Connected.Quay.Managed != nil && platform.Spec.Connected.Quay.Managed.Enabled {
			if err := r.ensureQuayCredentials(ctx, platform); err != nil {
				if isCRDNotFoundError(err) {
					crdMissing = true
				}
				log.FromContext(ctx).Error(err, "failed to ensure Quay credentials in pull-secret")
			}
		}
		osusEnabled := platform.Spec.Connected.Operators == nil ||
			platform.Spec.Connected.Operators.OSUS == nil ||
			!platform.Spec.Connected.Operators.OSUS.Disabled
		if osusEnabled {
			// Copy pull secret to OSUS namespace and cluster pull secret so UpdateService pods can pull graph images
			if err := r.ensureOSUSPullSecret(ctx); err != nil {
				log.FromContext(ctx).Error(err, "failed to ensure pull secret in OSUS namespace")
			}
			// Create/update the singleton UpdateService CR for graph support
			if err := r.ensureUpdateService(ctx, platform); err != nil {
				log.FromContext(ctx).Error(err, "failed to ensure UpdateService CR")
			}
			// Grant pipeline SA read access to UpdateService for OSUS discovery
			if err := r.ensurePipelineOSUSAccess(ctx); err != nil {
				log.FromContext(ctx).Error(err, "failed to ensure pipeline OSUS RBAC")
			}
		}

		// Reconcile ObjectBucketClaim for artifacts storage
		if err := r.reconcileArtifactsBucket(ctx, platform); err != nil {
			log.FromContext(ctx).Error(err, "failed to reconcile artifacts bucket")
		} else {
			platform.Status.Components = append(platform.Status.Components,
				mirrorv1.ComponentStatus{Name: "collection-artifacts", Status: "Running",
					Kind: "ObjectBucketClaim", APIGroup: "objectbucket.io", Namespace: architectNamespace},
			)
		}
		// Sync S3 config from ConfigMap to Secret for backend
		if err := r.syncS3ConfigToSecret(ctx, platform); err != nil {
			log.FromContext(ctx).Error(err, "failed to sync S3 config to secret")
		}
		// Ensure import script ConfigMap exists with the correct name
		if err := r.ensureImportScriptConfigMap(ctx); err != nil {
			log.FromContext(ctx).Error(err, "failed to ensure import script ConfigMap")
		}
		// Run network performance tuning before building pipeline template
		r.reconcileNetworkPerformance(ctx, platform)

		// Reconcile collection pipeline template
		if err := r.reconcileCollectionPipelineTemplate(ctx, platform); err != nil {
			if isCRDNotFoundError(err) {
				crdMissing = true
			}
			log.FromContext(ctx).Error(err, "failed to reconcile collection pipeline template")
		} else {
			platform.Status.Components = append(platform.Status.Components,
				mirrorv1.ComponentStatus{Name: "collection-pipeline-template", Status: "Running",
					Kind: "Pipeline", APIGroup: "tekton.dev", Namespace: architectNamespace},
			)
		}
	}

	// Aggregate collection history from CollectionPipeline resources.
	pipelines := &mirrorv1.CollectionPipelineList{}
	if err := r.List(ctx, pipelines); err == nil {
		var history []mirrorv1.CollectionInfo
		for _, p := range pipelines.Items {
			if p.Status.Version != "" && collectionVersionComplete(p.Status.Phase) {
				info := mirrorv1.CollectionInfo{
					Version:   p.Status.Version,
					Timestamp: metav1.Now(),
					Status:    p.Status.Phase,
				}
				history = append(history, info)
			}
		}
		if len(history) > 0 {
			platform.Status.CollectionHistory = history
			platform.Status.LastCollection = &history[len(history)-1]
		}
	}

	// Aggregate import history from MirrorImport resources.
	imports := &mirrorv1.MirrorImportList{}
	if err := r.List(ctx, imports); err == nil {
		var history []mirrorv1.ImportInfo
		for _, imp := range imports.Items {
			if imp.Status.Phase == "Complete" {
				version := imp.Spec.CollectionVersion
				if version == "" {
					version = imp.Name
				}
				info := mirrorv1.ImportInfo{
					Version:   version,
					Timestamp: imp.CreationTimestamp,
					Status:    imp.Status.Phase,
				}
				history = append(history, info)
			}
		}
		if len(history) > 0 {
			platform.Status.ImportHistory = history
			platform.Status.LastImport = &history[len(history)-1]
		}
	}

	platform.Status.Components = append(platform.Status.Components, mirrorv1.ComponentStatus{
		Name: "disconnected-platform", Status: "Running",
		Kind: "DisconnectedPlatform", APIGroup: "mirror.mirror.mathianasj.github.com",
	})

	// Set Ready condition to true only when airgapped reconciliation has no pending errors
	if !airgappedRequeue {
		r.setReadyCondition(platform, "ReconciliationSucceeded", "All components reconciled successfully")
	}

	// Only update status if it changed
	if reflect.DeepEqual(*originalStatus, platform.Status) {
		return ctrl.Result{}, nil
	}
	if err := r.Status().Update(ctx, platform); err != nil {
		// Ignore conflict errors - another reconciliation already updated it
		if !apierrors.IsConflict(err) {
			return ctrl.Result{}, err
		}
	}

	if airgappedRequeue {
		log.FromContext(ctx).Info("Airgapped operators still installing, requeuing reconciliation")
		return ctrl.Result{RequeueAfter: 30 * time.Second}, nil
	}

	if crdMissing {
		log.FromContext(ctx).Info("Some operator CRDs not yet available, requeuing until they appear")
		return ctrl.Result{RequeueAfter: 30 * time.Second}, nil
	}

	return ctrl.Result{}, nil
}

func collectionVersionComplete(phase string) bool {
	return phase == "Complete" || phase == "Succeeded"
}

func isCRDNotFoundError(err error) bool {
	return strings.Contains(err.Error(), "no matches for kind")
}

func (r *DisconnectedPlatformReconciler) cleanup(ctx context.Context, platform *mirrorv1.DisconnectedPlatform) (ctrl.Result, error) {
	if containsString(platform.GetFinalizers(), platformFinalizer) {
		if err := r.deleteArchitectResources(ctx, platform); err != nil {
			return ctrl.Result{}, err
		}
		r.deleteManagedKeycloak(ctx)
		r.deleteKeycloakPostgreSQL(ctx)
		r.deleteRHTASConfig(ctx)
		r.deleteRHTPAConfig(ctx)
		r.deleteRHTPAPostgreSQL(ctx)
		r.deleteRHTPAOBC(ctx)
		r.deleteQuayConfig(ctx)
		r.deleteUpdateService(ctx)
		r.deletePipelineOSUSAccess(ctx)
		r.deleteArchitectServiceAccount(ctx)
		r.deleteOAuthClients(ctx)
		r.deleteOperatorSecrets(ctx)
		r.deleteOperatorConfigMaps(ctx)
		r.deleteSubscriptions(ctx)
		r.deleteCSVs(ctx)
		r.deleteOperatorGroups(ctx)
		r.deleteAirgappedACM(ctx)
		r.deleteAirgappedResources(ctx)
		platform.SetFinalizers(removeString(platform.GetFinalizers(), platformFinalizer))
		return ctrl.Result{}, r.Update(ctx, platform)
	}
	return ctrl.Result{}, nil
}

type operatorDef struct {
	name      string
	pkg       string
	channel   string
	catalog   string
	catalogNS string
	ns        string
}

var defaultOperators = []operatorDef{
	{
		name:      "openshift-pipelines",
		pkg:       "openshift-pipelines-operator-rh",
		channel:   "latest",
		catalog:   "redhat-operators",
		catalogNS: "openshift-marketplace",
		ns:        "openshift-operators",
	},
	{
		name:      "rhbk-operator",
		pkg:       "rhbk-operator",
		channel:   "stable-v24",
		catalog:   "redhat-operators",
		catalogNS: "openshift-marketplace",
		ns:        architectNamespace,
	},
	{
		name:      "trusted-artifact-signer",
		pkg:       "rhtas-operator",
		channel:   "stable",
		catalog:   "redhat-operators",
		catalogNS: "openshift-marketplace",
		ns:        "openshift-operators", // RHTAS requires AllNamespaces mode
	},
	{
		name:      "trusted-profile-analyzer",
		pkg:       "rhtpa-operator",
		channel:   "stable-v1.1",
		catalog:   "redhat-operators",
		catalogNS: "openshift-marketplace",
		ns:        architectNamespace,
	},
	{
		name:      "quay-operator",
		pkg:       "quay-operator",
		channel:   "stable-3.13",
		catalog:   "redhat-operators",
		catalogNS: "openshift-marketplace",
		ns:        "openshift-operators",
	},
	{
		name:      "cincinnati-operator",
		pkg:       "cincinnati-operator",
		channel:   "v1",
		catalog:   "redhat-operators",
		catalogNS: "openshift-marketplace",
		ns:        "openshift-update-service",
	},
}

func getOperatorOverrides(platform *mirrorv1.DisconnectedPlatform) map[string]*mirrorv1.OLMSubscriptionConfig {
	if platform.Spec.Connected == nil || platform.Spec.Connected.Operators == nil {
		return nil
	}
	op := platform.Spec.Connected.Operators
	overrides := make(map[string]*mirrorv1.OLMSubscriptionConfig)
	if op.OpenShiftPipelines != nil {
		overrides["openshift-pipelines"] = op.OpenShiftPipelines
	}
	if op.Keycloak != nil {
		overrides["rhbk-operator"] = op.Keycloak
	}
	if op.RHTAS != nil {
		overrides["trusted-artifact-signer"] = op.RHTAS
	}
	if op.RHTPA != nil {
		overrides["trusted-profile-analyzer"] = op.RHTPA
	}
	if op.QuayOperator != nil {
		overrides["quay-operator"] = op.QuayOperator
	}
	if op.OSUS != nil {
		overrides["cincinnati-operator"] = op.OSUS
	}
	return overrides
}

func (r *DisconnectedPlatformReconciler) reconcileSubscriptions(ctx context.Context, platform *mirrorv1.DisconnectedPlatform) error {
	overrides := getOperatorOverrides(platform)

	var components []mirrorv1.ComponentStatus

	for _, op := range defaultOperators {
		var cfg *mirrorv1.OLMSubscriptionConfig
		if overrides != nil {
			cfg = overrides[op.name]
		}
		if cfg != nil && cfg.Disabled {
			components = append(components, mirrorv1.ComponentStatus{
				Name: op.name, Status: "Disabled",
				Kind: "Subscription", APIGroup: "operators.coreos.com", Namespace: op.ns,
			})
			continue
		}

		if err := r.ensureNamespace(ctx, op.ns); err != nil {
			components = append(components, mirrorv1.ComponentStatus{
				Name: op.name, Status: "Error",
				Kind: "Subscription", APIGroup: "operators.coreos.com", Namespace: op.ns,
			})
			platform.Status.Components = components
			return fmt.Errorf("namespace for %s: %w", op.name, err)
		}

		if err := r.ensureOperatorGroup(ctx, op); err != nil {
			components = append(components, mirrorv1.ComponentStatus{
				Name: op.name, Status: "Error",
				Kind: "Subscription", APIGroup: "operators.coreos.com", Namespace: op.ns,
			})
			platform.Status.Components = components
			return fmt.Errorf("operatorgroup for %s: %w", op.name, err)
		}

		if err := r.ensureSubscription(ctx, platform, op, cfg); err != nil {
			components = append(components, mirrorv1.ComponentStatus{
				Name: op.name, Status: "Error",
				Kind: "Subscription", APIGroup: "operators.coreos.com", Namespace: op.ns,
			})
			platform.Status.Components = components
			return fmt.Errorf("subscription for %s: %w", op.name, err)
		}

		compStatus := r.csvStatus(ctx, op)
		if compStatus == "" {
			compStatus = "Installing"
		}
		components = append(components, mirrorv1.ComponentStatus{
			Name: op.name, Status: compStatus,
			Kind: "Subscription", APIGroup: "operators.coreos.com", Namespace: op.ns,
		})

		// Enable console plugins for operators that provide them
		if compStatus == "Succeeded" {
			if op.name == "openshift-pipelines" {
				if err := r.enableConsolePluginInOperator(ctx, "pipelines-console-plugin"); err != nil {
					log.FromContext(ctx).Error(err, "failed to enable pipelines console plugin")
				}
			}
		}
	}

	platform.Status.Components = components

	// Reconcile RELATED_IMAGE_COMPONENT_QUAY if a custom Quay image is configured.
	if platform.Spec.Connected != nil &&
		platform.Spec.Connected.Quay != nil &&
		platform.Spec.Connected.Quay.Managed != nil &&
		platform.Spec.Connected.Quay.Managed.ComponentQuayImage != "" {
		if err := r.reconcileQuayComponentImage(ctx, platform.Spec.Connected.Quay.Managed.ComponentQuayImage); err != nil {
			log.FromContext(ctx).Error(err, "failed to reconcile RELATED_IMAGE_COMPONENT_QUAY")
		}
	}

	return nil
}

// reconcileQuayComponentImage sets or updates RELATED_IMAGE_COMPONENT_QUAY on the
// Quay operator Subscription so OLM uses the specified Quay image instead of the
// bundle default. This is a no-op when the Subscription does not exist yet.
func (r *DisconnectedPlatformReconciler) reconcileQuayComponentImage(ctx context.Context, image string) error {
	sub := &unstructured.Unstructured{}
	sub.SetGroupVersionKind(subscriptionGVK)
	sub.SetName("mirror-operator-quay-operator")
	sub.SetNamespace("openshift-operators")

	if err := r.Get(ctx, client.ObjectKeyFromObject(sub), sub); err != nil {
		return client.IgnoreNotFound(err)
	}

	envs, _, _ := unstructured.NestedSlice(sub.Object, "spec", "config", "env")

	// No-op if the value already matches.
	for _, e := range envs {
		em, ok := e.(map[string]interface{})
		if ok && em["name"] == "RELATED_IMAGE_COMPONENT_QUAY" && em["value"] == image {
			return nil
		}
	}

	// Replace or append RELATED_IMAGE_COMPONENT_QUAY, keeping other env vars.
	var newEnvs []interface{}
	for _, e := range envs {
		em, ok := e.(map[string]interface{})
		if ok && em["name"] == "RELATED_IMAGE_COMPONENT_QUAY" {
			continue
		}
		newEnvs = append(newEnvs, e)
	}
	newEnvs = append(newEnvs, map[string]interface{}{
		"name":  "RELATED_IMAGE_COMPONENT_QUAY",
		"value": image,
	})

	if err := unstructured.SetNestedSlice(sub.Object, newEnvs, "spec", "config", "env"); err != nil {
		return err
	}
	log.FromContext(ctx).Info("Setting RELATED_IMAGE_COMPONENT_QUAY on Quay subscription", "image", image)
	return r.Update(ctx, sub)
}

var airgappedOperators = []operatorDef{
	{
		name: "quay-operator",
		pkg:  "quay-operator",
		ns:   "openshift-operators",
	},
	{
		name: "cincinnati-operator",
		pkg:  "cincinnati-operator",
		ns:   "openshift-update-service",
	},
	{
		name: "openshift-pipelines",
		pkg:  "openshift-pipelines-operator-rh",
		ns:   "openshift-operators",
	},
}

func (r *DisconnectedPlatformReconciler) discoverPackageInfo(ctx context.Context, pkg string) (catalog, catalogNS, channel string, err error) {
	pm := &unstructured.Unstructured{}
	pm.SetGroupVersionKind(schema.GroupVersionKind{
		Group:   "packages.operators.coreos.com",
		Version: "v1",
		Kind:    "PackageManifest",
	})

	if err := r.Get(ctx, client.ObjectKey{Name: pkg, Namespace: "openshift-marketplace"}, pm); err != nil {
		return "", "", "", fmt.Errorf("PackageManifest %q not found: %w", pkg, err)
	}

	catalog, _, _ = unstructured.NestedString(pm.Object, "status", "catalogSource")
	catalogNS, _, _ = unstructured.NestedString(pm.Object, "status", "catalogSourceNamespace")
	channel, _, _ = unstructured.NestedString(pm.Object, "status", "defaultChannel")
	if catalog == "" {
		return "", "", "", fmt.Errorf("PackageManifest %q has no catalogSource in status", pkg)
	}

	return catalog, catalogNS, channel, nil
}

func (r *DisconnectedPlatformReconciler) reconcileAirgappedSubscriptions(ctx context.Context, platform *mirrorv1.DisconnectedPlatform) (needsRequeue bool, err error) {
	logger := log.FromContext(ctx)

	for _, op := range airgappedOperators {
		catalog, catalogNS, channel, err := r.discoverPackageInfo(ctx, op.pkg)
		if err != nil {
			logger.Info("Package not available yet, skipping subscription", "package", op.pkg, "error", err.Error())
			needsRequeue = true
			continue
		}
		op.catalog = catalog
		op.catalogNS = catalogNS
		op.channel = channel

		if err := r.ensureNamespace(ctx, op.ns); err != nil {
			return true, fmt.Errorf("namespace for %s: %w", op.name, err)
		}
		if err := r.ensureOperatorGroup(ctx, op); err != nil {
			return true, fmt.Errorf("operatorgroup for %s: %w", op.name, err)
		}
		if err := r.ensureSubscription(ctx, platform, op, nil); err != nil {
			return true, fmt.Errorf("subscription for %s: %w", op.name, err)
		}

		compStatus := r.csvStatus(ctx, op)
		if compStatus == "" {
			compStatus = "Installing"
		}
		if compStatus != "Succeeded" {
			needsRequeue = true
		}
		platform.Status.Components = append(platform.Status.Components,
			mirrorv1.ComponentStatus{
				Name: op.name, Status: compStatus,
				Kind: "Subscription", APIGroup: "operators.coreos.com", Namespace: op.ns,
			},
		)

		if compStatus == "Succeeded" {
			if op.name == "openshift-pipelines" {
				if err := r.enableConsolePluginInOperator(ctx, "pipelines-console-plugin"); err != nil {
					logger.Error(err, "failed to enable pipelines console plugin")
				}
			}
		}

		logger.Info("Ensured airgapped operator subscription", "operator", op.name, "catalog", catalog, "csvStatus", compStatus)
	}

	return needsRequeue, nil
}

func (r *DisconnectedPlatformReconciler) ensureNamespace(ctx context.Context, ns string) error {
	if ns == "openshift-operators" {
		return nil
	}
	n := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns}}
	if err := r.Get(ctx, client.ObjectKeyFromObject(n), n); err == nil {
		return nil
	} else if !apierrors.IsNotFound(err) {
		return err
	}
	return r.Create(ctx, n)
}

func (r *DisconnectedPlatformReconciler) csvStatus(ctx context.Context, op operatorDef) string {
	sub := &unstructured.Unstructured{}
	sub.SetGroupVersionKind(subscriptionGVK)
	sub.SetName("mirror-operator-" + op.name)
	sub.SetNamespace(op.ns)
	if err := r.Get(ctx, client.ObjectKeyFromObject(sub), sub); err != nil {
		return ""
	}
	csvName, _, _ := unstructured.NestedString(sub.Object, "status", "currentCSV")
	if csvName == "" {
		return ""
	}
	csv := &unstructured.Unstructured{}
	csv.SetGroupVersionKind(csvGVK)
	csv.SetName(csvName)
	csv.SetNamespace(op.ns)
	if err := r.Get(ctx, client.ObjectKeyFromObject(csv), csv); err != nil {
		return ""
	}
	phase, _, _ := unstructured.NestedString(csv.Object, "status", "phase")
	return phase
}

func (r *DisconnectedPlatformReconciler) reconcileRHTPAConfig(ctx context.Context, platform *mirrorv1.DisconnectedPlatform) error {
	cfg := platform.Spec.Connected.RHTPA
	if cfg == nil || cfg.Storage == nil {
		return nil
	}

	existingTPA := &unstructured.Unstructured{}
	existingTPA.SetGroupVersionKind(schema.GroupVersionKind{
		Group:   "rhtpa.io",
		Version: "v1",
		Kind:    "TrustedProfileAnalyzer",
	})
	existingTPA.SetName("mirror-operator-trusted-profile-analyzer")
	existingTPA.SetNamespace(architectNamespace)

	if err := r.Get(ctx, client.ObjectKeyFromObject(existingTPA), existingTPA); err == nil {
		// Check if OIDC is configured
		oidc, found, _ := unstructured.NestedMap(existingTPA.Object, "spec", "oidc")
		if found && len(oidc) > 0 {
			// Check if modules.createDatabase and modules.migrateDatabase are enabled
			modules, found, _ := unstructured.NestedMap(existingTPA.Object, "spec", "modules")
			if found {
				createDB, found, _ := unstructured.NestedMap(modules, "createDatabase")
				migrateDB, found2, _ := unstructured.NestedMap(modules, "migrateDatabase")

				createDBEnabled, _, _ := unstructured.NestedBool(createDB, "enabled")
				migrateDBEnabled, _, _ := unstructured.NestedBool(migrateDB, "enabled")

				if found && found2 && createDBEnabled && migrateDBEnabled {
					// TPA already has OIDC and database modules configured
					// Update redirect URIs in case route hostname changed
					ingress := &unstructured.Unstructured{}
					ingress.SetGroupVersionKind(schema.GroupVersionKind{
						Group:   "config.openshift.io",
						Version: "v1",
						Kind:    "Ingress",
					})
					ingress.SetName("cluster")
					if err := r.Get(ctx, client.ObjectKeyFromObject(ingress), ingress); err == nil {
						domain, _, _ := unstructured.NestedString(ingress.Object, "spec", "domain")
						keycloakHost := "keycloak." + domain

						// Get Keycloak admin credentials to ensure read-only scope
						adminSecret := &corev1.Secret{}
						if err := r.Get(ctx, client.ObjectKey{
							Name:      "mirror-operator-keycloak-initial-admin",
							Namespace: architectNamespace,
						}, adminSecret); err == nil {
							adminUser := string(adminSecret.Data["username"])
							adminPassword := string(adminSecret.Data["password"])

							httpClient := &http.Client{
								Transport: &http.Transport{
									TLSClientConfig: &tls.Config{InsecureSkipVerify: true},
								},
							}

							// Get admin token
							tokenURL := fmt.Sprintf("https://%s/realms/master/protocol/openid-connect/token", keycloakHost)
							tokenData := url.Values{}
							tokenData.Set("grant_type", "password")
							tokenData.Set("client_id", "admin-cli")
							tokenData.Set("username", adminUser)
							tokenData.Set("password", adminPassword)

							if tokenResp, err := httpClient.PostForm(tokenURL, tokenData); err == nil {
								defer tokenResp.Body.Close()
								var tokenResult map[string]interface{}
								if err := json.NewDecoder(tokenResp.Body).Decode(&tokenResult); err == nil {
									if adminToken, ok := tokenResult["access_token"].(string); ok && adminToken != "" {
										// Ensure read-only and create scopes exist
										if err := r.ensureTrustifyReadOnlyScope(ctx, keycloakHost, "trustify", adminToken, httpClient); err != nil {
											log.FromContext(ctx).Error(err, "Failed to ensure read-only scope")
										}
										if err := r.ensureTrustifyCreateScope(ctx, keycloakHost, "trustify", adminToken, httpClient); err != nil {
											log.FromContext(ctx).Error(err, "Failed to ensure create scope")
										}

										appDomain := "rhtpa." + domain

										// Ensure OIDC clients exist (frontend, cli)
										if err := r.ensureTrustifyOIDCClient(ctx, keycloakHost, "trustify", "frontend", appDomain, adminToken, httpClient, true); err != nil {
											log.FromContext(ctx).Error(err, "Failed to ensure frontend OIDC client")
										}
										if err := r.ensureTrustifyOIDCClient(ctx, keycloakHost, "trustify", "cli", appDomain, adminToken, httpClient, false); err != nil {
											log.FromContext(ctx).Error(err, "Failed to ensure CLI OIDC client")
										}

										// Assign scope to frontend and CLI clients
										if err := r.assignScopeToTrustifyClients(ctx, keycloakHost, "trustify", adminToken, httpClient); err != nil {
											log.FromContext(ctx).Error(err, "Failed to assign scope to clients")
										}
									}
								}
							}
						}

						if err := r.updateTrustifyRedirectURIs(ctx, keycloakHost, "trustify", "frontend"); err != nil {
							log.FromContext(ctx).Error(err, "Failed to update Keycloak redirect URIs for RHTPA")
						}
					}

					// Update S3 storage and importer sources configuration
					needsUpdate := false

					// Create OBC and configure S3 storage
					obcName := "rhtpa-storage"
					obcConfigMap := &corev1.ConfigMap{}
					obcSecret := &corev1.Secret{}
					if err := r.Get(ctx, client.ObjectKey{Name: obcName, Namespace: architectNamespace}, obcConfigMap); err == nil {
						if err := r.Get(ctx, client.ObjectKey{Name: obcName, Namespace: architectNamespace}, obcSecret); err == nil {
							bucketName := obcConfigMap.Data["BUCKET_NAME"]
							accessKey := string(obcSecret.Data["AWS_ACCESS_KEY_ID"])
							secretKey := string(obcSecret.Data["AWS_SECRET_ACCESS_KEY"])

							// Get external S3 route - must have https:// prefix for trustify
							s3Route := &unstructured.Unstructured{}
							s3Route.SetGroupVersionKind(schema.GroupVersionKind{
								Group:   "route.openshift.io",
								Version: "v1",
								Kind:    "Route",
							})
							s3Endpoint := "https://s3.openshift-storage.svc"
							if err := r.Get(ctx, client.ObjectKey{Name: "s3", Namespace: "openshift-storage"}, s3Route); err == nil {
								if host, found, _ := unstructured.NestedString(s3Route.Object, "spec", "host"); found && host != "" {
									s3Endpoint = "https://" + host
								}
							}

							if err := unstructured.SetNestedMap(existingTPA.Object, map[string]interface{}{
								"type":      "s3",
								"bucket":    bucketName,
								"region":    s3Endpoint,
								"accessKey": accessKey,
								"secretKey": secretKey,
								"pathStyle": true,
							}, "spec", "storage"); err == nil {
								needsUpdate = true
								log.FromContext(ctx).Info("Updated TPA storage to S3")
							}
						}
					}

					// Update importer sources
					if err := unstructured.SetNestedMap(existingTPA.Object, map[string]interface{}{
						"enabled":   true,
						"importers": buildRHTPAImportersMap(cfg.Importers),
					}, "spec", "modules", "createImporters"); err == nil {
						needsUpdate = true
					}

					// Ensure cluster CA bundle is mounted and tls.additionalTrustAnchor is set
					if err := unstructured.SetNestedSlice(existingTPA.Object, []interface{}{
						map[string]interface{}{
							"name": clusterCAVolumeName,
							"configMap": map[string]interface{}{
								"name": clusterCABundleName,
							},
						},
					}, "spec", "extraVolumes"); err == nil {
						needsUpdate = true
					}
					if err := unstructured.SetNestedSlice(existingTPA.Object, []interface{}{
						map[string]interface{}{
							"name":      clusterCAVolumeName,
							"mountPath": clusterCAMountPath,
							"readOnly":  true,
						},
					}, "spec", "extraVolumeMounts"); err == nil {
						needsUpdate = true
					}
					if err := unstructured.SetNestedField(existingTPA.Object, clusterCAFilePath, "spec", "tls", "additionalTrustAnchor"); err == nil {
						needsUpdate = true
					}
					unstructured.RemoveNestedField(existingTPA.Object, "spec", "extraEnv")

					if needsUpdate {
						if updateErr := r.Update(ctx, existingTPA); updateErr != nil {
							log.FromContext(ctx).Error(updateErr, "Failed to update TPA")
						} else {
							log.FromContext(ctx).Info("Updated TPA with S3 storage and importer sources")
						}
					}

					return nil
				}
			}
		}
		// Delete existing TPA to recreate with OIDC and database modules
		log.FromContext(ctx).Info("Deleting existing TPA to update configuration")
		if err := r.Delete(ctx, existingTPA); err != nil {
			return fmt.Errorf("failed to delete existing TPA for update: %w", err)
		}
		// Wait a moment for deletion to complete
		time.Sleep(2 * time.Second)
	} else if !apierrors.IsNotFound(err) {
		return err
	}

	ingress := &unstructured.Unstructured{}
	ingress.SetGroupVersionKind(schema.GroupVersionKind{
		Group:   "config.openshift.io",
		Version: "v1",
		Kind:    "Ingress",
	})
	ingress.SetName("cluster")
	if err := r.Get(ctx, client.ObjectKeyFromObject(ingress), ingress); err != nil {
		return fmt.Errorf("failed to get cluster ingress: %w", err)
	}
	domain, _, _ := unstructured.NestedString(ingress.Object, "spec", "domain")
	appDomain := "rhtpa." + domain

	// Configure OIDC for TPA using managed Keycloak if OIDC not explicitly provided
	// Note: We'll update the redirect URIs after TPA creates its route
	var issuerURL string
	if cfg.OIDC != nil && cfg.OIDC.Issuer != "" {
		// Use explicitly provided OIDC configuration
		issuerURL = cfg.OIDC.Issuer
	} else {
		// Create trustify realm (OIDC client redirect URIs will be updated later)
		keycloakHost := "keycloak." + domain
		realmName := "trustify"

		if err := r.ensureTrustifyRealmAndOIDC(ctx, keycloakHost, realmName, appDomain); err != nil {
			return fmt.Errorf("failed to configure TPA OIDC in Keycloak: %w", err)
		}

		issuerURL = fmt.Sprintf("https://%s/realms/%s", keycloakHost, realmName)
	}

	// Configure database - use managed PostgreSQL if not explicitly provided
	var dbHost, dbName, dbUser, dbPassword string
	if cfg.Database != nil && cfg.Database.Host != "" && cfg.Database.Host != "postgres.example.com" {
		// Use explicitly provided database
		dbHost = cfg.Database.Host
		dbName = cfg.Database.Name
		dbUser = cfg.Database.Username
		dbPassword = cfg.Database.Password
	} else {
		// Create managed PostgreSQL for TPA
		var err error
		dbHost, dbName, dbUser, dbPassword, err = r.ensureRHTPAPostgreSQL(ctx, cfg.DatabaseStorageSize, cfg.DatabaseMaxStorageSize)
		if err != nil {
			return fmt.Errorf("failed to create managed PostgreSQL for TPA: %w", err)
		}
		log.FromContext(ctx).Info("Using managed PostgreSQL for TPA", "host", dbHost)
	}

	spec := map[string]interface{}{
		"appDomain": appDomain,
		"openshift": map[string]interface{}{
			"useServiceCa": true,
		},
		"tls": map[string]interface{}{
			"additionalTrustAnchor": clusterCAFilePath,
		},
		"extraVolumes": []interface{}{
			map[string]interface{}{
				"name": clusterCAVolumeName,
				"configMap": map[string]interface{}{
					"name": clusterCABundleName,
				},
			},
		},
		"extraVolumeMounts": []interface{}{
			map[string]interface{}{
				"name":      clusterCAVolumeName,
				"mountPath": clusterCAMountPath,
				"readOnly":  true,
			},
		},
		"database": map[string]interface{}{
			"host":     dbHost,
			"name":     dbName,
			"username": dbUser,
			"password": dbPassword,
		},
		"createDatabase": map[string]interface{}{
			"enabled":  true,
			"image":    map[string]interface{}{},
			"name":     dbName,
			"username": "postgres",
			"password": "postgres",
		},
		"migrateDatabase": map[string]interface{}{
			"enabled": true,
			"image":   map[string]interface{}{},
		},
		"modules": map[string]interface{}{
			"createDatabase": map[string]interface{}{
				"enabled": true,
				"image":   map[string]interface{}{},
			},
			"migrateDatabase": map[string]interface{}{
				"enabled": true,
				"image":   map[string]interface{}{},
			},
			"importer": map[string]interface{}{
				"enabled":     true,
				"concurrency": 1,
				"replicas":    1,
				"resources": map[string]interface{}{
					"requests": map[string]interface{}{
						"cpu":    "1",
						"memory": "8Gi",
					},
				},
			},
			"createImporters": map[string]interface{}{
				"enabled":   true,
				"importers": buildRHTPAImportersMap(cfg.Importers),
			},
			"server": map[string]interface{}{
				"enabled":  true,
				"replicas": 1,
				"resources": map[string]interface{}{
					"requests": map[string]interface{}{
						"cpu":    "1",
						"memory": "8Gi",
					},
				},
			},
		},
	}

	// Add OIDC configuration per TPA Helm chart schema
	if issuerURL != "" {
		spec["oidc"] = map[string]interface{}{
			"clients": map[string]interface{}{
				"frontend": map[string]interface{}{
					"clientId": "frontend",
					// frontend is a public client (no clientSecret field)
				},
				"cli": map[string]interface{}{
					"clientId": "cli",
					"clientSecret": map[string]interface{}{
						"valueFrom": map[string]interface{}{
							"secretKeyRef": map[string]interface{}{
								"name": "rhtpa-oidc-cli-secret",
								"key":  "clientSecret",
							},
						},
					},
				},
			},
			"insecure":  false,
			"loadUser":  true,
			"issuerUrl": issuerURL,
		}
	}

	st := map[string]interface{}{}

	// Create ObjectBucketClaim for S3 storage (avoids RWO PVC issues with multiple pods)
	obcName := "rhtpa-storage"
	obc := &unstructured.Unstructured{}
	obc.SetGroupVersionKind(schema.GroupVersionKind{
		Group:   "objectbucket.io",
		Version: "v1alpha1",
		Kind:    "ObjectBucketClaim",
	})
	obc.SetName(obcName)
	obc.SetNamespace(architectNamespace)
	obc.Object["spec"] = map[string]interface{}{
		"generateBucketName": obcName,
		"storageClassName":   "openshift-storage.noobaa.io",
	}

	if getErr := r.Get(ctx, client.ObjectKeyFromObject(obc), obc); apierrors.IsNotFound(getErr) {
		if createErr := r.Create(ctx, obc); createErr != nil {
			return fmt.Errorf("failed to create RHTPA storage OBC: %w", createErr)
		}
		log.FromContext(ctx).Info("Created RHTPA storage ObjectBucketClaim")
	}

	// Get S3 credentials from OBC ConfigMap and Secret
	obcConfigMap := &corev1.ConfigMap{}
	if err := r.Get(ctx, client.ObjectKey{Name: obcName, Namespace: architectNamespace}, obcConfigMap); err != nil {
		return fmt.Errorf("failed to get RHTPA storage OBC ConfigMap: %w", err)
	}

	obcSecret := &corev1.Secret{}
	if err := r.Get(ctx, client.ObjectKey{Name: obcName, Namespace: architectNamespace}, obcSecret); err != nil {
		return fmt.Errorf("failed to get RHTPA storage OBC Secret: %w", err)
	}

	bucketName := obcConfigMap.Data["BUCKET_NAME"]
	accessKey := string(obcSecret.Data["AWS_ACCESS_KEY_ID"])
	secretKey := string(obcSecret.Data["AWS_SECRET_ACCESS_KEY"])

	// Get external S3 route for TPA
	// Per trustify code: region must start with http:// or https:// to be recognized as custom endpoint
	s3Route := &unstructured.Unstructured{}
	s3Route.SetGroupVersionKind(schema.GroupVersionKind{
		Group:   "route.openshift.io",
		Version: "v1",
		Kind:    "Route",
	})
	s3Endpoint := "https://s3.openshift-storage.svc" // fallback to internal with https://
	if err := r.Get(ctx, client.ObjectKey{Name: "s3", Namespace: "openshift-storage"}, s3Route); err == nil {
		if host, found, _ := unstructured.NestedString(s3Route.Object, "spec", "host"); found && host != "" {
			s3Endpoint = "https://" + host // Must have https:// prefix for trustify to recognize as custom endpoint
		}
	}

	// Configure S3 storage for TPA
	// Region field with https:// prefix is interpreted as custom endpoint by trustify
	st["type"] = "s3"
	st["bucket"] = bucketName
	st["region"] = s3Endpoint
	st["accessKey"] = accessKey
	st["secretKey"] = secretKey
	st["pathStyle"] = true // NooBaa uses path-style URLs

	spec["storage"] = st

	newTPA := &unstructured.Unstructured{}
	newTPA.SetGroupVersionKind(schema.GroupVersionKind{
		Group:   "rhtpa.io",
		Version: "v1",
		Kind:    "TrustedProfileAnalyzer",
	})
	newTPA.SetName("mirror-operator-trusted-profile-analyzer")
	newTPA.SetNamespace(architectNamespace)
	newTPA.Object["spec"] = spec

	// Create or update TPA
	currentTPA := &unstructured.Unstructured{}
	currentTPA.SetGroupVersionKind(schema.GroupVersionKind{
		Group:   "rhtpa.io",
		Version: "v1",
		Kind:    "TrustedProfileAnalyzer",
	})

	getErr := r.Get(ctx, client.ObjectKey{Name: "mirror-operator-trusted-profile-analyzer", Namespace: architectNamespace}, currentTPA)
	if getErr == nil {
		// TPA exists, update it
		newTPA.SetResourceVersion(currentTPA.GetResourceVersion())
		if updateErr := r.Update(ctx, newTPA); updateErr != nil {
			return updateErr
		}
	} else if apierrors.IsNotFound(getErr) {
		// TPA doesn't exist, create it
		if createErr := r.Create(ctx, newTPA); createErr != nil {
			return createErr
		}
	} else {
		return getErr
	}

	// Update Keycloak frontend client redirect URIs with actual RHTPA route hostname
	// Only if using managed Keycloak
	if cfg.OIDC == nil || cfg.OIDC.Issuer == "" {
		keycloakHost := "keycloak." + domain
		if err := r.updateTrustifyRedirectURIs(ctx, keycloakHost, "trustify", "frontend"); err != nil {
			log.FromContext(ctx).Error(err, "Failed to update Keycloak redirect URIs for RHTPA, OAuth may not work")
		}
	}

	return nil
}

func (r *DisconnectedPlatformReconciler) deleteRHTPAConfig(ctx context.Context) {
	tpa := &unstructured.Unstructured{}
	tpa.SetGroupVersionKind(schema.GroupVersionKind{
		Group:   "rhtpa.io",
		Version: "v1",
		Kind:    "TrustedProfileAnalyzer",
	})
	tpa.SetName("mirror-operator-trusted-profile-analyzer")
	tpa.SetNamespace(architectNamespace)
	if err := r.Delete(ctx, tpa); err != nil && !apierrors.IsNotFound(err) {
		log.FromContext(ctx).Error(err, "failed to delete RHTPA config")
	}
}

func (r *DisconnectedPlatformReconciler) deleteSubscriptions(ctx context.Context) {
	logger := log.FromContext(ctx)
	for _, op := range append(defaultOperators, airgappedOperators...) {
		sub := &unstructured.Unstructured{}
		sub.SetGroupVersionKind(subscriptionGVK)
		sub.SetName("mirror-operator-" + op.name)
		sub.SetNamespace(op.ns)
		if err := r.Delete(ctx, sub); err != nil && !apierrors.IsNotFound(err) {
			logger.Error(err, "failed to delete Subscription", "name", "mirror-operator-"+op.name)
		}
	}
}

// deleteCSVs removes ClusterServiceVersions for all managed operators (connected and
// airgapped). OLM does not cascade-delete CSVs when their Subscription is removed, so
// explicit cleanup is required on DisconnectedPlatform teardown.
func (r *DisconnectedPlatformReconciler) deleteCSVs(ctx context.Context) {
	logger := log.FromContext(ctx)
	allOps := append(defaultOperators, airgappedOperators...)

	// Collect the unique namespaces we need to scan.
	namespaceSeen := map[string]bool{}
	for _, op := range allOps {
		namespaceSeen[op.ns] = true
	}

	for ns := range namespaceSeen {
		csvList := &unstructured.UnstructuredList{}
		csvList.SetGroupVersionKind(schema.GroupVersionKind{
			Group:   csvGVK.Group,
			Version: csvGVK.Version,
			Kind:    csvGVK.Kind + "List",
		})
		if err := r.List(ctx, csvList, client.InNamespace(ns)); err != nil {
			if !apierrors.IsNotFound(err) && !isCRDNotFoundError(err) {
				logger.Error(err, "failed to list CSVs for cleanup", "namespace", ns)
			}
			continue
		}
		for i := range csvList.Items {
			csv := &csvList.Items[i]
			for _, op := range allOps {
				if strings.HasPrefix(csv.GetName(), op.pkg+".") {
					if err := r.Delete(ctx, csv); err != nil && !apierrors.IsNotFound(err) {
						logger.Error(err, "failed to delete CSV", "name", csv.GetName(), "namespace", ns)
					}
					break
				}
			}
		}
	}
}

func (r *DisconnectedPlatformReconciler) deleteOperatorGroups(ctx context.Context) {
	logger := log.FromContext(ctx)
	for _, op := range defaultOperators {
		if op.ns == "openshift-operators" {
			continue
		}
		og := &unstructured.Unstructured{}
		og.SetGroupVersionKind(operatorGroupGVK)
		og.SetName("mirror-operator-" + op.name)
		og.SetNamespace(op.ns)
		if err := r.Delete(ctx, og); err != nil && !apierrors.IsNotFound(err) {
			logger.Error(err, "failed to delete OperatorGroup", "name", "mirror-operator-"+op.name)
		}
	}
}

func (r *DisconnectedPlatformReconciler) deleteKeycloakPostgreSQL(ctx context.Context) {
	logger := log.FromContext(ctx)

	sts := &appsv1.StatefulSet{ObjectMeta: metav1.ObjectMeta{Name: "keycloak-postgresql", Namespace: architectNamespace}}
	if err := r.Delete(ctx, sts); err != nil && !apierrors.IsNotFound(err) {
		logger.Error(err, "failed to delete Keycloak PostgreSQL StatefulSet")
	}

	svc := &corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: "keycloak-postgresql", Namespace: architectNamespace}}
	if err := r.Delete(ctx, svc); err != nil && !apierrors.IsNotFound(err) {
		logger.Error(err, "failed to delete Keycloak PostgreSQL Service")
	}

	pvc := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: "keycloak-postgresql-data", Namespace: architectNamespace}}
	if err := r.Delete(ctx, pvc); err != nil && !apierrors.IsNotFound(err) {
		logger.Error(err, "failed to delete Keycloak PostgreSQL PVC")
	}

	secret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "keycloak-db-secret", Namespace: architectNamespace}}
	if err := r.Delete(ctx, secret); err != nil && !apierrors.IsNotFound(err) {
		logger.Error(err, "failed to delete Keycloak DB secret")
	}
}

func (r *DisconnectedPlatformReconciler) deleteRHTPAPostgreSQL(ctx context.Context) {
	logger := log.FromContext(ctx)

	sts := &appsv1.StatefulSet{ObjectMeta: metav1.ObjectMeta{Name: "rhtpa-postgresql", Namespace: architectNamespace}}
	if err := r.Delete(ctx, sts); err != nil && !apierrors.IsNotFound(err) {
		logger.Error(err, "failed to delete RHTPA PostgreSQL StatefulSet")
	}

	svc := &corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: "rhtpa-postgresql", Namespace: architectNamespace}}
	if err := r.Delete(ctx, svc); err != nil && !apierrors.IsNotFound(err) {
		logger.Error(err, "failed to delete RHTPA PostgreSQL Service")
	}

	pvc := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: "rhtpa-postgresql-data", Namespace: architectNamespace}}
	if err := r.Delete(ctx, pvc); err != nil && !apierrors.IsNotFound(err) {
		logger.Error(err, "failed to delete RHTPA PostgreSQL PVC")
	}

	secret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "rhtpa-db-credentials", Namespace: architectNamespace}}
	if err := r.Delete(ctx, secret); err != nil && !apierrors.IsNotFound(err) {
		logger.Error(err, "failed to delete RHTPA DB credentials secret")
	}
}

func (r *DisconnectedPlatformReconciler) deleteRHTPAOBC(ctx context.Context) {
	obc := &unstructured.Unstructured{}
	obc.SetGroupVersionKind(schema.GroupVersionKind{
		Group: "objectbucket.io", Version: "v1alpha1", Kind: "ObjectBucketClaim",
	})
	obc.SetName("rhtpa-storage")
	obc.SetNamespace(architectNamespace)
	if err := r.Delete(ctx, obc); err != nil && !apierrors.IsNotFound(err) {
		log.FromContext(ctx).Error(err, "failed to delete RHTPA ObjectBucketClaim")
	}
}

func (r *DisconnectedPlatformReconciler) deleteQuayConfig(ctx context.Context) {
	logger := log.FromContext(ctx)

	quay := &unstructured.Unstructured{}
	quay.SetGroupVersionKind(schema.GroupVersionKind{
		Group: "quay.redhat.com", Version: "v1", Kind: "QuayRegistry",
	})
	quay.SetName("mirror-operator-quay")
	quay.SetNamespace(architectNamespace)
	if err := r.Delete(ctx, quay); err != nil && !apierrors.IsNotFound(err) {
		logger.Error(err, "failed to delete QuayRegistry")
	}

	cert := &unstructured.Unstructured{}
	cert.SetGroupVersionKind(certificateGVK)
	cert.SetName("quay-certificate")
	cert.SetNamespace(architectNamespace)
	if err := r.Delete(ctx, cert); err != nil && !apierrors.IsNotFound(err) {
		logger.Error(err, "failed to delete Quay certificate")
	}
}

func (r *DisconnectedPlatformReconciler) deleteUpdateService(ctx context.Context) {
	logger := log.FromContext(ctx)

	us := &unstructured.Unstructured{}
	us.SetGroupVersionKind(schema.GroupVersionKind{
		Group: "updateservice.operator.openshift.io", Version: "v1", Kind: "UpdateService",
	})
	us.SetName("update-service-oc-mirror")
	us.SetNamespace("openshift-update-service")
	if err := r.Delete(ctx, us); err != nil && !apierrors.IsNotFound(err) {
		logger.Error(err, "failed to delete UpdateService")
	}

	secret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "pull-secret", Namespace: "openshift-update-service"}}
	if err := r.Delete(ctx, secret); err != nil && !apierrors.IsNotFound(err) {
		logger.Error(err, "failed to delete OSUS pull secret")
	}
}

func (r *DisconnectedPlatformReconciler) deletePipelineOSUSAccess(ctx context.Context) {
	logger := log.FromContext(ctx)

	cr := &rbacv1.ClusterRole{ObjectMeta: metav1.ObjectMeta{Name: "mirror-operator-pipeline-osus-reader"}}
	if err := r.Delete(ctx, cr); err != nil && !apierrors.IsNotFound(err) {
		logger.Error(err, "failed to delete pipeline OSUS ClusterRole")
	}

	crb := &rbacv1.ClusterRoleBinding{ObjectMeta: metav1.ObjectMeta{Name: "mirror-operator-pipeline-osus-reader"}}
	if err := r.Delete(ctx, crb); err != nil && !apierrors.IsNotFound(err) {
		logger.Error(err, "failed to delete pipeline OSUS ClusterRoleBinding")
	}
}

func (r *DisconnectedPlatformReconciler) deleteArchitectServiceAccount(ctx context.Context) {
	logger := log.FromContext(ctx)

	sa := &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: "airgap-architect-backend", Namespace: architectNamespace}}
	if err := r.Delete(ctx, sa); err != nil && !apierrors.IsNotFound(err) {
		logger.Error(err, "failed to delete architect ServiceAccount")
	}

	role := &rbacv1.Role{ObjectMeta: metav1.ObjectMeta{Name: "airgap-architect-backend", Namespace: architectNamespace}}
	if err := r.Delete(ctx, role); err != nil && !apierrors.IsNotFound(err) {
		logger.Error(err, "failed to delete architect Role")
	}

	rb := &rbacv1.RoleBinding{ObjectMeta: metav1.ObjectMeta{Name: "airgap-architect-backend", Namespace: architectNamespace}}
	if err := r.Delete(ctx, rb); err != nil && !apierrors.IsNotFound(err) {
		logger.Error(err, "failed to delete architect RoleBinding")
	}
}

func (r *DisconnectedPlatformReconciler) deleteOAuthClients(ctx context.Context) {
	logger := log.FromContext(ctx)
	for _, name := range []string{"keycloak-trusted-artifact-signer", "keycloak-trustify"} {
		oc := &unstructured.Unstructured{}
		oc.SetGroupVersionKind(schema.GroupVersionKind{
			Group: "oauth.openshift.io", Version: "v1", Kind: "OAuthClient",
		})
		oc.SetName(name)
		if err := r.Delete(ctx, oc); err != nil && !apierrors.IsNotFound(err) {
			logger.Error(err, "failed to delete OAuthClient", "name", name)
		}
	}
}

func (r *DisconnectedPlatformReconciler) deleteOperatorSecrets(ctx context.Context) {
	logger := log.FromContext(ctx)
	secretNames := []string{
		"pull-secret",
		"mirror-operator-keycloak-client-secret",
		"quay-api-token",
		"quay-robot-credentials",
		"rhtpa-oidc-cli-secret",
	}
	for _, name := range secretNames {
		secret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: architectNamespace}}
		if err := r.Delete(ctx, secret); err != nil && !apierrors.IsNotFound(err) {
			logger.Error(err, "failed to delete Secret", "name", name)
		}
	}
}

func (r *DisconnectedPlatformReconciler) deleteOperatorConfigMaps(ctx context.Context) {
	logger := log.FromContext(ctx)
	cmNames := []string{
		clusterCABundleName,
		serviceCAConfigMap,
		combinedCABundleName,
		"airgap-architect-import-script",
	}
	for _, name := range cmNames {
		cm := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: architectNamespace}}
		if err := r.Delete(ctx, cm); err != nil && !apierrors.IsNotFound(err) {
			logger.Error(err, "failed to delete ConfigMap", "name", name)
		}
	}
}

func (r *DisconnectedPlatformReconciler) updateTrustifyRedirectURIs(ctx context.Context, keycloakHost, realmName, clientID string) error {
	logger := log.FromContext(ctx)

	// Get the TPA resource to check ownership
	tpa := &unstructured.Unstructured{}
	tpa.SetGroupVersionKind(schema.GroupVersionKind{
		Group:   "rhtpa.io",
		Version: "v1",
		Kind:    "TrustedProfileAnalyzer",
	})
	tpa.SetName("mirror-operator-trusted-profile-analyzer")
	tpa.SetNamespace(architectNamespace)
	if err := r.Get(ctx, client.ObjectKeyFromObject(tpa), tpa); err != nil {
		return fmt.Errorf("failed to get TPA resource: %w", err)
	}
	tpaUID := tpa.GetUID()

	// Find Ingress resources owned by the TPA
	ingressList := &unstructured.UnstructuredList{}
	ingressList.SetGroupVersionKind(schema.GroupVersionKind{
		Group:   "networking.k8s.io",
		Version: "v1",
		Kind:    "Ingress",
	})
	if err := r.List(ctx, ingressList, client.InNamespace(architectNamespace)); err != nil {
		return fmt.Errorf("failed to list ingresses: %w", err)
	}

	var rhtpaServerURL string
	for _, ingress := range ingressList.Items {
		// Check if this ingress is owned by the TPA
		ownerRefs := ingress.GetOwnerReferences()
		for _, owner := range ownerRefs {
			if owner.UID == tpaUID && owner.Kind == "TrustedProfileAnalyzer" {
				// This is an ingress owned by TPA - check if it's the server ingress
				ingressName := ingress.GetName()
				if strings.Contains(ingressName, "server") {
					// Get hostname from ingress status
					rules, found, _ := unstructured.NestedSlice(ingress.Object, "spec", "rules")
					if found && len(rules) > 0 {
						if ruleMap, ok := rules[0].(map[string]interface{}); ok {
							if host, found, _ := unstructured.NestedString(ruleMap, "host"); found && host != "" {
								rhtpaServerURL = "https://" + host
								logger.Info("Found RHTPA server hostname from Ingress", "hostname", host, "ingress", ingressName)
								break
							}
						}
					}
				}
			}
		}
		if rhtpaServerURL != "" {
			break
		}
	}

	if rhtpaServerURL == "" {
		return fmt.Errorf("RHTPA server ingress not found yet or hostname not set")
	}

	// Get Keycloak admin token
	adminSecret := &corev1.Secret{}
	if err := r.Get(ctx, client.ObjectKey{
		Name:      "mirror-operator-keycloak-initial-admin",
		Namespace: architectNamespace,
	}, adminSecret); err != nil {
		return fmt.Errorf("failed to get Keycloak admin credentials: %w", err)
	}
	adminPassword := string(adminSecret.Data["password"])

	httpClient := &http.Client{
		Transport: &http.Transport{
			TLSClientConfig: &tls.Config{InsecureSkipVerify: true},
		},
		Timeout: 30 * time.Second,
	}

	// Get admin token
	tokenURL := fmt.Sprintf("https://%s/realms/master/protocol/openid-connect/token", keycloakHost)
	tokenData := url.Values{}
	tokenData.Set("client_id", "admin-cli")
	tokenData.Set("username", "admin")
	tokenData.Set("password", adminPassword)
	tokenData.Set("grant_type", "password")

	tokenResp, err := httpClient.PostForm(tokenURL, tokenData)
	if err != nil {
		return fmt.Errorf("failed to get admin token: %w", err)
	}
	defer tokenResp.Body.Close()

	var tokenResult map[string]interface{}
	if err := json.NewDecoder(tokenResp.Body).Decode(&tokenResult); err != nil {
		return fmt.Errorf("failed to decode token response: %w", err)
	}

	adminToken, ok := tokenResult["access_token"].(string)
	if !ok {
		return fmt.Errorf("no access token in response")
	}

	// Find the client by clientId
	clientsURL := fmt.Sprintf("https://%s/admin/realms/%s/clients?clientId=%s", keycloakHost, realmName, clientID)
	req, _ := http.NewRequest("GET", clientsURL, nil)
	req.Header.Set("Authorization", "Bearer "+adminToken)

	resp, err := httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("failed to check client: %w", err)
	}
	defer resp.Body.Close()

	var clients []map[string]interface{}
	if err := json.NewDecoder(resp.Body).Decode(&clients); err != nil {
		return fmt.Errorf("failed to decode clients: %w", err)
	}

	if len(clients) == 0 {
		return fmt.Errorf("client %s not found in realm %s", clientID, realmName)
	}

	// Update redirect URIs
	clientUUID := clients[0]["id"].(string)
	updateURL := fmt.Sprintf("https://%s/admin/realms/%s/clients/%s", keycloakHost, realmName, clientUUID)
	updateData := map[string]interface{}{
		"redirectUris": []string{rhtpaServerURL + "/*"},
		"webOrigins":   []string{"*"},
	}
	updateJSON, _ := json.Marshal(updateData)
	req, _ = http.NewRequest("PUT", updateURL, bytes.NewReader(updateJSON))
	req.Header.Set("Authorization", "Bearer "+adminToken)
	req.Header.Set("Content-Type", "application/json")

	resp, err = httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("failed to update client: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusNoContent {
		body, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("failed to update client redirect URIs: status %d, body: %s", resp.StatusCode, string(body))
	}

	logger.Info("Updated OIDC client redirect URIs", "clientId", clientID, "rhtpaURL", rhtpaServerURL)
	return nil
}

func (r *DisconnectedPlatformReconciler) ensureTrustifyRealmAndOIDC(ctx context.Context, keycloakHost, realmName, appDomain string) error {
	logger := log.FromContext(ctx)

	// Get Keycloak admin credentials
	adminSecret := &corev1.Secret{}
	if err := r.Get(ctx, client.ObjectKey{
		Name:      "mirror-operator-keycloak-initial-admin",
		Namespace: architectNamespace,
	}, adminSecret); err != nil {
		return fmt.Errorf("failed to get Keycloak admin credentials: %w", err)
	}

	adminUser := string(adminSecret.Data["username"])
	adminPassword := string(adminSecret.Data["password"])

	httpClient := &http.Client{
		Transport: &http.Transport{
			TLSClientConfig: &tls.Config{InsecureSkipVerify: true},
		},
	}

	// Get admin access token
	tokenURL := fmt.Sprintf("https://%s/realms/master/protocol/openid-connect/token", keycloakHost)
	tokenData := url.Values{}
	tokenData.Set("grant_type", "password")
	tokenData.Set("client_id", "admin-cli")
	tokenData.Set("username", adminUser)
	tokenData.Set("password", adminPassword)

	tokenResp, err := httpClient.PostForm(tokenURL, tokenData)
	if err != nil {
		return fmt.Errorf("failed to get admin token: %w", err)
	}
	defer tokenResp.Body.Close()

	if tokenResp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(tokenResp.Body)
		return fmt.Errorf("failed to get admin token: status %d, body: %s", tokenResp.StatusCode, string(body))
	}

	var tokenResult map[string]interface{}
	if err := json.NewDecoder(tokenResp.Body).Decode(&tokenResult); err != nil {
		return fmt.Errorf("failed to decode token response: %w", err)
	}

	adminToken, ok := tokenResult["access_token"].(string)
	if !ok || adminToken == "" {
		return fmt.Errorf("no access token in response")
	}

	// Check if trustify realm exists
	realmURL := fmt.Sprintf("https://%s/admin/realms/%s", keycloakHost, realmName)
	req, _ := http.NewRequest("GET", realmURL, nil)
	req.Header.Set("Authorization", "Bearer "+adminToken)

	resp, err := httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("failed to check realm: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusNotFound {
		// Create trustify realm
		logger.Info("Creating trustify realm in Keycloak")

		realmConfig := map[string]interface{}{
			"realm":       realmName,
			"enabled":     true,
			"displayName": "Trusted Profile Analyzer",
		}

		realmJSON, _ := json.Marshal(realmConfig)
		req, _ := http.NewRequest("POST", fmt.Sprintf("https://%s/admin/realms", keycloakHost), bytes.NewReader(realmJSON))
		req.Header.Set("Authorization", "Bearer "+adminToken)
		req.Header.Set("Content-Type", "application/json")

		resp, err := httpClient.Do(req)
		if err != nil {
			return fmt.Errorf("failed to create realm: %w", err)
		}
		defer resp.Body.Close()

		if resp.StatusCode != http.StatusCreated {
			body, _ := io.ReadAll(resp.Body)
			return fmt.Errorf("failed to create realm: status %d, body: %s", resp.StatusCode, string(body))
		}

		logger.Info("Successfully created trustify realm")
	}

	// Create read-only and create client scopes for Trustify authorization
	if err := r.ensureTrustifyReadOnlyScope(ctx, keycloakHost, realmName, adminToken, httpClient); err != nil {
		logger.Error(err, "failed to create read-only client scope", "realm", realmName)
		// Continue even if scope creation fails - it might already exist
	}
	if err := r.ensureTrustifyCreateScope(ctx, keycloakHost, realmName, adminToken, httpClient); err != nil {
		logger.Error(err, "failed to create create:document client scope", "realm", realmName)
		// Continue even if scope creation fails - it might already exist
	}

	// Create frontend public OIDC client
	if err := r.ensureTrustifyOIDCClient(ctx, keycloakHost, realmName, "frontend", appDomain, adminToken, httpClient, true); err != nil {
		return fmt.Errorf("failed to create frontend OIDC client: %w", err)
	}

	// Create CLI confidential OIDC client
	if err := r.ensureTrustifyOIDCClient(ctx, keycloakHost, realmName, "cli", appDomain, adminToken, httpClient, false); err != nil {
		return fmt.Errorf("failed to create CLI OIDC client: %w", err)
	}

	return nil
}

func (r *DisconnectedPlatformReconciler) ensureTrustifyReadOnlyScope(ctx context.Context, keycloakHost, realmName, adminToken string, httpClient *http.Client) error {
	logger := log.FromContext(ctx)

	// Create the read:document client scope for read-only access to Trustify APIs
	scopeName := "read:document"

	// Check if scope already exists
	scopesURL := fmt.Sprintf("https://%s/admin/realms/%s/client-scopes", keycloakHost, realmName)
	req, _ := http.NewRequest("GET", scopesURL, nil)
	req.Header.Set("Authorization", "Bearer "+adminToken)

	resp, err := httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("failed to list client scopes: %w", err)
	}
	defer resp.Body.Close()

	var scopes []map[string]interface{}
	if err := json.NewDecoder(resp.Body).Decode(&scopes); err != nil {
		return fmt.Errorf("failed to decode client scopes: %w", err)
	}

	// Check if scope already exists
	scopeExists := false
	for _, scope := range scopes {
		if name, ok := scope["name"].(string); ok && name == scopeName {
			scopeExists = true
			logger.Info("Client scope already exists", "scope", scopeName, "realm", realmName)
			break
		}
	}

	if !scopeExists {
		// Create the client scope
		scopeConfig := map[string]interface{}{
			"name":        scopeName,
			"description": "Read-only access to Trustify documents (advisories, SBOMs, etc.)",
			"protocol":    "openid-connect",
			"attributes": map[string]interface{}{
				"include.in.token.scope":    "true",
				"display.on.consent.screen": "false",
			},
		}

		scopeJSON, _ := json.Marshal(scopeConfig)
		req, _ = http.NewRequest("POST", scopesURL, bytes.NewReader(scopeJSON))
		req.Header.Set("Authorization", "Bearer "+adminToken)
		req.Header.Set("Content-Type", "application/json")

		resp, err = httpClient.Do(req)
		if err != nil {
			return fmt.Errorf("failed to create client scope: %w", err)
		}
		defer resp.Body.Close()

		if resp.StatusCode != http.StatusCreated {
			body, _ := io.ReadAll(resp.Body)
			return fmt.Errorf("failed to create client scope: status %d, body: %s", resp.StatusCode, string(body))
		}

		logger.Info("Created read-only client scope", "scope", scopeName, "realm", realmName)
	}

	return nil
}

func (r *DisconnectedPlatformReconciler) ensureTrustifyCreateScope(ctx context.Context, keycloakHost, realmName, adminToken string, httpClient *http.Client) error {
	logger := log.FromContext(ctx)

	// Create the create:document client scope for write access to Trustify APIs (SBOM uploads)
	scopeName := "create:document"

	// Check if scope already exists
	scopesURL := fmt.Sprintf("https://%s/admin/realms/%s/client-scopes", keycloakHost, realmName)
	req, _ := http.NewRequest("GET", scopesURL, nil)
	req.Header.Set("Authorization", "Bearer "+adminToken)

	resp, err := httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("failed to list client scopes: %w", err)
	}
	defer resp.Body.Close()

	var scopes []map[string]interface{}
	if err := json.NewDecoder(resp.Body).Decode(&scopes); err != nil {
		return fmt.Errorf("failed to decode client scopes: %w", err)
	}

	// Check if scope already exists
	scopeExists := false
	for _, scope := range scopes {
		if name, ok := scope["name"].(string); ok && name == scopeName {
			scopeExists = true
			logger.Info("Client scope already exists", "scope", scopeName, "realm", realmName)
			break
		}
	}

	if !scopeExists {
		// Create the client scope
		scopeConfig := map[string]interface{}{
			"name":        scopeName,
			"description": "Write access to Trustify documents (create SBOMs, advisories, etc.)",
			"protocol":    "openid-connect",
			"attributes": map[string]interface{}{
				"include.in.token.scope":    "true",
				"display.on.consent.screen": "false",
			},
		}

		scopeJSON, _ := json.Marshal(scopeConfig)
		req, _ = http.NewRequest("POST", scopesURL, bytes.NewReader(scopeJSON))
		req.Header.Set("Authorization", "Bearer "+adminToken)
		req.Header.Set("Content-Type", "application/json")

		resp, err = httpClient.Do(req)
		if err != nil {
			return fmt.Errorf("failed to create client scope: %w", err)
		}
		defer resp.Body.Close()

		if resp.StatusCode != http.StatusCreated {
			body, _ := io.ReadAll(resp.Body)
			return fmt.Errorf("failed to create client scope: status %d, body: %s", resp.StatusCode, string(body))
		}

		logger.Info("Created create:document client scope", "scope", scopeName, "realm", realmName)
	}

	return nil
}

func (r *DisconnectedPlatformReconciler) ensureTrustifyOIDCClient(ctx context.Context, keycloakHost, realmName, clientID, appDomain, adminToken string, httpClient *http.Client, isPublic bool) error {
	logger := log.FromContext(ctx)

	// Find RHTPA server hostname by looking for Ingress owned by TrustedProfileAnalyzer
	var actualAppDomain string
	tpaList := &unstructured.UnstructuredList{}
	tpaList.SetGroupVersionKind(schema.GroupVersionKind{
		Group:   "charts.trustification.dev",
		Version: "v1alpha1",
		Kind:    "TrustedProfileAnalyzerList",
	})
	if err := r.List(ctx, tpaList); err == nil && len(tpaList.Items) > 0 {
		tpa := tpaList.Items[0]
		tpaUID := tpa.GetUID()

		// Find Ingresses owned by this TPA
		ingressList := &unstructured.UnstructuredList{}
		ingressList.SetGroupVersionKind(schema.GroupVersionKind{
			Group:   "networking.k8s.io",
			Version: "v1",
			Kind:    "IngressList",
		})
		if err := r.List(ctx, ingressList, client.InNamespace(tpa.GetNamespace())); err == nil {
			for _, ingress := range ingressList.Items {
				for _, owner := range ingress.GetOwnerReferences() {
					if owner.UID == tpaUID {
						// Found the Ingress owned by TPA
						if rules, found, _ := unstructured.NestedSlice(ingress.Object, "spec", "rules"); found && len(rules) > 0 {
							if rule, ok := rules[0].(map[string]interface{}); ok {
								if host, ok := rule["host"].(string); ok && host != "" {
									actualAppDomain = host
									logger.Info("Found RHTPA server hostname from Ingress", "hostname", actualAppDomain, "client", clientID)
									break
								}
							}
						}
					}
				}
				if actualAppDomain != "" {
					break
				}
			}
		}
	}

	// Fall back to the passed appDomain if we couldn't find the Ingress
	if actualAppDomain == "" {
		actualAppDomain = appDomain
		logger.Info("Using fallback appDomain for RHTPA", "appDomain", actualAppDomain, "client", clientID)
	}

	// Check if client exists
	clientsURL := fmt.Sprintf("https://%s/admin/realms/%s/clients?clientId=%s", keycloakHost, realmName, clientID)
	req, _ := http.NewRequest("GET", clientsURL, nil)
	req.Header.Set("Authorization", "Bearer "+adminToken)

	resp, err := httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("failed to check client: %w", err)
	}
	defer resp.Body.Close()

	var clients []map[string]interface{}
	if err := json.NewDecoder(resp.Body).Decode(&clients); err != nil {
		return fmt.Errorf("failed to decode clients response: %w", err)
	}

	var clientUUID string
	var clientSecret string

	if len(clients) > 0 {
		// Client already exists - update its configuration
		logger.Info("OIDC client already exists, updating configuration", "clientId", clientID, "public", isPublic)
		clientUUID = clients[0]["id"].(string)

		// Update redirect URIs and client type
		updateURL := fmt.Sprintf("https://%s/admin/realms/%s/clients/%s", keycloakHost, realmName, clientUUID)
		updateData := map[string]interface{}{
			"redirectUris":              []string{fmt.Sprintf("https://%s/*", actualAppDomain)},
			"webOrigins":                []string{"*"},
			"publicClient":              isPublic,
			"serviceAccountsEnabled":    !isPublic, // Enable service accounts for confidential clients
			"directAccessGrantsEnabled": !isPublic, // Enable direct access for confidential clients
		}
		updateJSON, _ := json.Marshal(updateData)
		req, _ = http.NewRequest("PUT", updateURL, bytes.NewReader(updateJSON))
		req.Header.Set("Authorization", "Bearer "+adminToken)
		req.Header.Set("Content-Type", "application/json")

		resp, err = httpClient.Do(req)
		if err != nil {
			return fmt.Errorf("failed to update client: %w", err)
		}
		defer resp.Body.Close()

		if resp.StatusCode != http.StatusNoContent {
			body, _ := io.ReadAll(resp.Body)
			logger.Error(fmt.Errorf("unexpected status"), "failed to update client configuration", "status", resp.StatusCode, "body", string(body))
		}

		// For confidential clients, get the client secret
		if !isPublic {
			secretURL := fmt.Sprintf("https://%s/admin/realms/%s/clients/%s/client-secret", keycloakHost, realmName, clientUUID)
			secretReq, _ := http.NewRequest("GET", secretURL, nil)
			secretReq.Header.Set("Authorization", "Bearer "+adminToken)

			secretResp, err := httpClient.Do(secretReq)
			if err == nil {
				defer secretResp.Body.Close()
				var secretData map[string]interface{}
				if json.NewDecoder(secretResp.Body).Decode(&secretData) == nil {
					if secret, ok := secretData["value"].(string); ok {
						clientSecret = secret
					}
				}
			}
		}
	} else {
		// Create OIDC client
		logger.Info("Creating TPA OIDC client", "clientId", clientID, "public", isPublic)

		clientConfig := map[string]interface{}{
			"clientId":                  clientID,
			"enabled":                   true,
			"protocol":                  "openid-connect",
			"publicClient":              isPublic,
			"standardFlowEnabled":       true,
			"directAccessGrantsEnabled": !isPublic, // Only confidential clients need this
			"serviceAccountsEnabled":    !isPublic, // Only confidential clients can be service accounts
			"redirectUris":              []string{fmt.Sprintf("https://%s/*", actualAppDomain)},
			"webOrigins":                []string{"*"},
		}

		// Generate secret for confidential clients
		if !isPublic {
			clientSecret = generateRandomString(32)
			clientConfig["secret"] = clientSecret
		}

		clientJSON, _ := json.Marshal(clientConfig)
		req, _ = http.NewRequest("POST", fmt.Sprintf("https://%s/admin/realms/%s/clients", keycloakHost, realmName), bytes.NewReader(clientJSON))
		req.Header.Set("Authorization", "Bearer "+adminToken)
		req.Header.Set("Content-Type", "application/json")

		resp, err = httpClient.Do(req)
		if err != nil {
			return fmt.Errorf("failed to create client: %w", err)
		}
		defer resp.Body.Close()

		if resp.StatusCode != http.StatusCreated {
			body, _ := io.ReadAll(resp.Body)
			return fmt.Errorf("failed to create client: status %d, body: %s", resp.StatusCode, string(body))
		}

		if isPublic {
			logger.Info("Successfully created TPA OIDC public client", "clientId", clientID)
		} else {
			logger.Info("Successfully created TPA OIDC confidential client", "clientId", clientID)
		}

		// Get the client UUID for newly created client
		clientsURL := fmt.Sprintf("https://%s/admin/realms/%s/clients?clientId=%s", keycloakHost, realmName, clientID)
		req, _ = http.NewRequest("GET", clientsURL, nil)
		req.Header.Set("Authorization", "Bearer "+adminToken)

		resp, err = httpClient.Do(req)
		if err == nil {
			defer resp.Body.Close()
			var clients []map[string]interface{}
			if json.NewDecoder(resp.Body).Decode(&clients) == nil && len(clients) > 0 {
				clientUUID = clients[0]["id"].(string)
			}
		}
	}

	// Assign read:document scope to the client
	if clientUUID != "" {
		if err := r.assignReadScopeToClient(ctx, keycloakHost, realmName, clientUUID, adminToken, httpClient); err != nil {
			logger.Error(err, "failed to assign read scope to client", "clientId", clientID)
		}
	}

	// Store client secret for the CLI confidential client
	if !isPublic && clientSecret != "" {
		var secretName string
		switch clientID {
		case "cli":
			secretName = "rhtpa-oidc-cli-secret"
		default:
			return nil
		}

		secret := &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{
				Name:      secretName,
				Namespace: architectNamespace,
			},
			StringData: map[string]string{
				"clientSecret": clientSecret,
			},
		}

		existingSecret := &corev1.Secret{}
		if err := r.Get(ctx, client.ObjectKeyFromObject(secret), existingSecret); apierrors.IsNotFound(err) {
			if err := r.Create(ctx, secret); err != nil {
				return fmt.Errorf("failed to create %s client secret: %w", clientID, err)
			}
			logger.Info("Created client secret", "clientId", clientID, "secretName", secret.Name)
		} else if err == nil {
			// Update existing secret
			existingSecret.StringData = secret.StringData
			if err := r.Update(ctx, existingSecret); err != nil {
				return fmt.Errorf("failed to update %s client secret: %w", clientID, err)
			}
			logger.Info("Updated client secret", "clientId", clientID, "secretName", secret.Name)
		}
	}

	return nil
}

func (r *DisconnectedPlatformReconciler) assignScopeToTrustifyClients(ctx context.Context, keycloakHost, realmName, adminToken string, httpClient *http.Client) error {
	logger := log.FromContext(ctx)

	for _, clientID := range []string{"frontend", "cli"} {
		// Get client UUID
		clientsURL := fmt.Sprintf("https://%s/admin/realms/%s/clients?clientId=%s", keycloakHost, realmName, clientID)
		req, _ := http.NewRequest("GET", clientsURL, nil)
		req.Header.Set("Authorization", "Bearer "+adminToken)

		resp, err := httpClient.Do(req)
		if err != nil {
			logger.Error(err, "failed to get client UUID", "clientId", clientID)
			continue
		}
		defer resp.Body.Close()

		var clients []map[string]interface{}
		if err := json.NewDecoder(resp.Body).Decode(&clients); err != nil {
			logger.Error(err, "failed to decode clients response", "clientId", clientID)
			continue
		}

		if len(clients) == 0 {
			logger.Info("Client not found", "clientId", clientID)
			continue
		}

		clientUUID := clients[0]["id"].(string)

		// Assign read:document scope to all clients
		if err := r.assignReadScopeToClient(ctx, keycloakHost, realmName, clientUUID, adminToken, httpClient); err != nil {
			logger.Error(err, "failed to assign read scope", "clientId", clientID)
		} else {
			logger.Info("Assigned read:document scope to client", "clientId", clientID)
		}

		// Assign create:document scope to cli for SBOM uploads
		if clientID == "cli" {
			if err := r.assignScopeToClient(ctx, keycloakHost, realmName, clientUUID, "create:document", adminToken, httpClient); err != nil {
				logger.Error(err, "failed to assign create scope", "clientId", clientID)
			} else {
				logger.Info("Assigned create:document scope to client", "clientId", clientID)
			}
		}

		// Assign trustify-manager role to CLI service account for create permissions
		if clientID == "cli" {
			if err := r.assignRoleToServiceAccountByClient(ctx, keycloakHost, realmName, clientUUID, "trustify-manager", adminToken, httpClient); err != nil {
				logger.Error(err, "failed to assign trustify-manager role to service account", "clientId", clientID, "clientUUID", clientUUID)
			} else {
				logger.Info("Assigned trustify-manager role to service account", "clientId", clientID, "clientUUID", clientUUID)
			}
		}
	}

	return nil
}

func (r *DisconnectedPlatformReconciler) assignReadScopeToClient(ctx context.Context, keycloakHost, realmName, clientUUID, adminToken string, httpClient *http.Client) error {
	return r.assignScopeToClient(ctx, keycloakHost, realmName, clientUUID, "read:document", adminToken, httpClient)
}

func (r *DisconnectedPlatformReconciler) assignScopeToClient(ctx context.Context, keycloakHost, realmName, clientUUID, scopeName, adminToken string, httpClient *http.Client) error {
	logger := log.FromContext(ctx)

	// Get the scope UUID
	scopeListURL := fmt.Sprintf("https://%s/admin/realms/%s/client-scopes", keycloakHost, realmName)
	scopeReq, _ := http.NewRequest("GET", scopeListURL, nil)
	scopeReq.Header.Set("Authorization", "Bearer "+adminToken)
	scopeReq.Header.Set("Content-Type", "application/json")

	scopeResp, err := httpClient.Do(scopeReq)
	if err != nil {
		return fmt.Errorf("failed to list client scopes: %w", err)
	}
	defer scopeResp.Body.Close()

	if scopeResp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(scopeResp.Body)
		return fmt.Errorf("failed to list client scopes: %s - %s", scopeResp.Status, string(body))
	}

	var scopes []map[string]interface{}
	if err := json.NewDecoder(scopeResp.Body).Decode(&scopes); err != nil {
		return fmt.Errorf("failed to decode client scopes response: %w", err)
	}

	// Find scope UUID
	var scopeUUID string
	for _, scope := range scopes {
		if scope["name"] == scopeName {
			scopeUUID = scope["id"].(string)
			break
		}
	}

	if scopeUUID == "" {
		return fmt.Errorf("%s scope not found", scopeName)
	}

	// Assign scope as default client scope
	assignURL := fmt.Sprintf("https://%s/admin/realms/%s/clients/%s/default-client-scopes/%s", keycloakHost, realmName, clientUUID, scopeUUID)
	assignReq, _ := http.NewRequest("PUT", assignURL, nil)
	assignReq.Header.Set("Authorization", "Bearer "+adminToken)
	assignReq.Header.Set("Content-Type", "application/json")

	assignResp, err := httpClient.Do(assignReq)
	if err != nil {
		return fmt.Errorf("failed to assign scope to client: %w", err)
	}
	defer assignResp.Body.Close()

	if assignResp.StatusCode != http.StatusNoContent && assignResp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(assignResp.Body)
		return fmt.Errorf("failed to assign scope to client: %s - %s", assignResp.Status, string(body))
	}

	logger.Info("Assigned read:document scope to client", "clientUUID", clientUUID)
	return nil
}

// ensureTrustifyManagerRole ensures the trustify-manager realm role exists, creating it if necessary
func (r *DisconnectedPlatformReconciler) ensureTrustifyManagerRole(ctx context.Context, keycloakHost, realmName, adminToken string, httpClient *http.Client) error {
	logger := log.FromContext(ctx)

	// Check if role exists
	roleURL := fmt.Sprintf("https://%s/admin/realms/%s/roles/trustify-manager", keycloakHost, realmName)
	roleReq, _ := http.NewRequest("GET", roleURL, nil)
	roleReq.Header.Set("Authorization", "Bearer "+adminToken)

	roleResp, err := httpClient.Do(roleReq)
	if err != nil {
		return fmt.Errorf("failed to check for trustify-manager role: %w", err)
	}
	defer roleResp.Body.Close()

	if roleResp.StatusCode == 200 {
		// Role already exists
		logger.Info("trustify-manager role already exists", "realm", realmName)
		return nil
	}

	if roleResp.StatusCode != 404 {
		body, _ := io.ReadAll(roleResp.Body)
		return fmt.Errorf("unexpected status checking role (status %d): %s", roleResp.StatusCode, string(body))
	}

	// Role doesn't exist, create it
	logger.Info("Creating trustify-manager role", "realm", realmName)

	createRoleURL := fmt.Sprintf("https://%s/admin/realms/%s/roles", keycloakHost, realmName)
	roleData := map[string]interface{}{
		"name":        "trustify-manager",
		"description": "Trustify manager role with full access to Trustify/TPA APIs for creating and managing documents",
		"composite":   false,
		"clientRole":  false,
	}
	roleJSON, _ := json.Marshal(roleData)

	createReq, _ := http.NewRequest("POST", createRoleURL, bytes.NewReader(roleJSON))
	createReq.Header.Set("Authorization", "Bearer "+adminToken)
	createReq.Header.Set("Content-Type", "application/json")

	createResp, err := httpClient.Do(createReq)
	if err != nil {
		return fmt.Errorf("failed to create trustify-manager role: %w", err)
	}
	defer createResp.Body.Close()

	if createResp.StatusCode != 201 {
		body, _ := io.ReadAll(createResp.Body)
		return fmt.Errorf("failed to create role (status %d): %s", createResp.StatusCode, string(body))
	}

	logger.Info("Successfully created trustify-manager role", "realm", realmName)
	return nil
}

// assignRoleToServiceAccountByClient assigns a realm role to a service account user for a given client UUID
func (r *DisconnectedPlatformReconciler) assignRoleToServiceAccountByClient(ctx context.Context, keycloakHost, realmName, clientUUID, roleName, adminToken string, httpClient *http.Client) error {
	logger := log.FromContext(ctx)

	// Ensure the trustify-manager role exists before trying to assign it
	if roleName == "trustify-manager" {
		if err := r.ensureTrustifyManagerRole(ctx, keycloakHost, realmName, adminToken, httpClient); err != nil {
			return fmt.Errorf("failed to ensure trustify-manager role exists: %w", err)
		}
	}

	// Get the service account user for this client
	saURL := fmt.Sprintf("https://%s/admin/realms/%s/clients/%s/service-account-user", keycloakHost, realmName, clientUUID)
	saReq, _ := http.NewRequest("GET", saURL, nil)
	saReq.Header.Set("Authorization", "Bearer "+adminToken)

	saResp, err := httpClient.Do(saReq)
	if err != nil {
		return fmt.Errorf("failed to get service account user: %w", err)
	}
	defer saResp.Body.Close()

	if saResp.StatusCode != 200 {
		body, _ := io.ReadAll(saResp.Body)
		return fmt.Errorf("failed to get service account user (status %d): %s", saResp.StatusCode, string(body))
	}

	var saUser map[string]interface{}
	if err := json.NewDecoder(saResp.Body).Decode(&saUser); err != nil {
		return fmt.Errorf("failed to decode service account user: %w", err)
	}

	userUUID, ok := saUser["id"].(string)
	if !ok {
		return fmt.Errorf("service account user ID not found in response")
	}

	// Get the role
	rolesURL := fmt.Sprintf("https://%s/admin/realms/%s/roles/%s", keycloakHost, realmName, roleName)
	roleReq, _ := http.NewRequest("GET", rolesURL, nil)
	roleReq.Header.Set("Authorization", "Bearer "+adminToken)

	roleResp, err := httpClient.Do(roleReq)
	if err != nil {
		return fmt.Errorf("failed to get role: %w", err)
	}
	defer roleResp.Body.Close()

	if roleResp.StatusCode == 404 {
		return fmt.Errorf("role not found: %s", roleName)
	}

	var role map[string]interface{}
	if err := json.NewDecoder(roleResp.Body).Decode(&role); err != nil {
		return fmt.Errorf("failed to decode role: %w", err)
	}

	// Assign the role to the service account user
	assignURL := fmt.Sprintf("https://%s/admin/realms/%s/users/%s/role-mappings/realm", keycloakHost, realmName, userUUID)
	assignData := []map[string]interface{}{role}
	assignJSON, _ := json.Marshal(assignData)

	assignReq, _ := http.NewRequest("POST", assignURL, bytes.NewReader(assignJSON))
	assignReq.Header.Set("Authorization", "Bearer "+adminToken)
	assignReq.Header.Set("Content-Type", "application/json")

	assignResp, err := httpClient.Do(assignReq)
	if err != nil {
		return fmt.Errorf("failed to assign role: %w", err)
	}
	defer assignResp.Body.Close()

	if assignResp.StatusCode != 204 {
		body, _ := io.ReadAll(assignResp.Body)
		return fmt.Errorf("failed to assign role (status %d): %s", assignResp.StatusCode, string(body))
	}

	logger.Info("Successfully assigned role to service account", "userUUID", userUUID, "role", roleName)
	return nil
}

func (r *DisconnectedPlatformReconciler) assignRoleToServiceAccount(ctx context.Context, keycloakHost, realmName, username, roleName, adminToken string, httpClient *http.Client) error {
	logger := log.FromContext(ctx)

	// Get the user UUID for the service account
	usersURL := fmt.Sprintf("https://%s/admin/realms/%s/users?username=%s&exact=true", keycloakHost, realmName, username)
	userReq, _ := http.NewRequest("GET", usersURL, nil)
	userReq.Header.Set("Authorization", "Bearer "+adminToken)

	userResp, err := httpClient.Do(userReq)
	if err != nil {
		return fmt.Errorf("failed to get service account user: %w", err)
	}
	defer userResp.Body.Close()

	var users []map[string]interface{}
	if err := json.NewDecoder(userResp.Body).Decode(&users); err != nil {
		return fmt.Errorf("failed to decode users response: %w", err)
	}

	if len(users) == 0 {
		return fmt.Errorf("service account user not found: %s", username)
	}

	userUUID := users[0]["id"].(string)

	// Get the role UUID
	rolesURL := fmt.Sprintf("https://%s/admin/realms/%s/roles/%s", keycloakHost, realmName, roleName)
	roleReq, _ := http.NewRequest("GET", rolesURL, nil)
	roleReq.Header.Set("Authorization", "Bearer "+adminToken)

	roleResp, err := httpClient.Do(roleReq)
	if err != nil {
		return fmt.Errorf("failed to get role: %w", err)
	}
	defer roleResp.Body.Close()

	if roleResp.StatusCode == 404 {
		return fmt.Errorf("role not found: %s", roleName)
	}

	var role map[string]interface{}
	if err := json.NewDecoder(roleResp.Body).Decode(&role); err != nil {
		return fmt.Errorf("failed to decode role response: %w", err)
	}

	roleUUID := role["id"].(string)

	// Assign the role to the user
	roleMapping := []map[string]interface{}{
		{
			"id":   roleUUID,
			"name": roleName,
		},
	}

	roleMappingJSON, _ := json.Marshal(roleMapping)
	assignURL := fmt.Sprintf("https://%s/admin/realms/%s/users/%s/role-mappings/realm", keycloakHost, realmName, userUUID)
	assignReq, _ := http.NewRequest("POST", assignURL, bytes.NewReader(roleMappingJSON))
	assignReq.Header.Set("Authorization", "Bearer "+adminToken)
	assignReq.Header.Set("Content-Type", "application/json")

	assignResp, err := httpClient.Do(assignReq)
	if err != nil {
		return fmt.Errorf("failed to assign role: %w", err)
	}
	defer assignResp.Body.Close()

	if assignResp.StatusCode != http.StatusNoContent && assignResp.StatusCode != http.StatusOK && assignResp.StatusCode != http.StatusCreated {
		body, _ := io.ReadAll(assignResp.Body)
		// If status is 409, the role is already assigned - that's fine
		if assignResp.StatusCode == 409 {
			logger.Info("Role already assigned to service account", "username", username, "role", roleName)
			return nil
		}
		return fmt.Errorf("failed to assign role: %s - %s", assignResp.Status, string(body))
	}

	logger.Info("Assigned role to service account", "username", username, "role", roleName)
	return nil
}

func buildRHTPAImportersMap(importers *mirrorv1.RHTPAImportersConfig) map[string]interface{} {
	m := map[string]interface{}{
		"redhat-csaf": map[string]interface{}{
			"csaf": map[string]interface{}{
				"disabled": false,
			},
		},
	}
	if importers != nil {
		if importers.RedHatSBOMs {
			m["redhat-sboms"] = map[string]interface{}{
				"sbom": map[string]interface{}{
					"disabled": false,
				},
			}
		}
		if importers.CVE {
			m["cve"] = map[string]interface{}{
				"cve": map[string]interface{}{
					"disabled": false,
				},
			}
		}
		if importers.OSVGitHub {
			m["osv-github"] = map[string]interface{}{
				"osv": map[string]interface{}{
					"disabled": false,
				},
			}
		}
	}
	return m
}

func (r *DisconnectedPlatformReconciler) ensureRHTPAPostgreSQL(ctx context.Context, storageSize, maxStorageSize string) (string, string, string, string, error) {
	// Create PostgreSQL StatefulSet for TPA persistence
	// Returns: host, dbname, username, password, error
	logger := log.FromContext(ctx)

	if storageSize == "" {
		storageSize = "50Gi"
	}
	if maxStorageSize == "" {
		maxStorageSize = "200Gi"
	}

	dbName := "rhtpadb"
	dbUser := "rhtpa"
	dbPassword := "rhtpa-db-password-" + generateRandomString(16)
	serviceName := "rhtpa-postgresql"
	pvcName := "rhtpa-postgresql-data"

	// Create database credentials secret
	dbSecret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "rhtpa-db-credentials",
			Namespace: architectNamespace,
		},
		StringData: map[string]string{
			"username": dbUser,
			"password": dbPassword,
			"database": dbName,
		},
	}
	existingSecret := &corev1.Secret{}
	if err := r.Get(ctx, client.ObjectKeyFromObject(dbSecret), existingSecret); apierrors.IsNotFound(err) {
		if err := r.Create(ctx, dbSecret); err != nil {
			return "", "", "", "", fmt.Errorf("failed to create TPA database secret: %w", err)
		}
	} else if err == nil {
		// Secret exists, read password from it
		dbPassword = string(existingSecret.Data["password"])
	}

	// Create PVC
	requestedSize := resource.MustParse(storageSize)
	pvc := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name:      pvcName,
			Namespace: architectNamespace,
			Labels: map[string]string{
				"app": "rhtpa-postgresql",
			},
		},
		Spec: corev1.PersistentVolumeClaimSpec{
			AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
			Resources: corev1.VolumeResourceRequirements{
				Requests: corev1.ResourceList{
					corev1.ResourceStorage: requestedSize,
				},
			},
		},
	}
	existingPVC := &corev1.PersistentVolumeClaim{}
	if err := r.Get(ctx, client.ObjectKeyFromObject(pvc), existingPVC); apierrors.IsNotFound(err) {
		if err := r.Create(ctx, pvc); err != nil {
			return "", "", "", "", fmt.Errorf("failed to create TPA PostgreSQL PVC: %w", err)
		}
	} else if err == nil {
		// Auto-expand: check if PVC usage exceeds 80% of capacity
		r.autoExpandPVC(ctx, existingPVC, maxStorageSize, logger)
	}

	// Create PostgreSQL StatefulSet
	sts := &appsv1.StatefulSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "rhtpa-postgresql",
			Namespace: architectNamespace,
			Labels: map[string]string{
				"app": "rhtpa-postgresql",
			},
		},
		Spec: appsv1.StatefulSetSpec{
			ServiceName: serviceName,
			Replicas:    func() *int32 { r := int32(1); return &r }(),
			Selector: &metav1.LabelSelector{
				MatchLabels: map[string]string{
					"app": "rhtpa-postgresql",
				},
			},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels: map[string]string{
						"app": "rhtpa-postgresql",
					},
				},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{
						{
							Name:  "postgresql",
							Image: "registry.redhat.io/rhel9/postgresql-15:latest",
							Env: []corev1.EnvVar{
								{Name: "POSTGRESQL_USER", Value: dbUser},
								{Name: "POSTGRESQL_PASSWORD", Value: dbPassword},
								{Name: "POSTGRESQL_DATABASE", Value: dbName},
								{Name: "POSTGRESQL_ADMIN_PASSWORD", Value: "postgres"},
							},
							Ports: []corev1.ContainerPort{
								{ContainerPort: 5432, Name: "postgresql"},
							},
							VolumeMounts: []corev1.VolumeMount{
								{Name: "data", MountPath: "/var/lib/pgsql/data"},
							},
						},
					},
					Volumes: []corev1.Volume{
						{
							Name: "data",
							VolumeSource: corev1.VolumeSource{
								PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{
									ClaimName: pvcName,
								},
							},
						},
					},
				},
			},
		},
	}
	existingSts := &appsv1.StatefulSet{}
	if err := r.Get(ctx, client.ObjectKeyFromObject(sts), existingSts); apierrors.IsNotFound(err) {
		if err := r.Create(ctx, sts); err != nil {
			return "", "", "", "", fmt.Errorf("failed to create TPA PostgreSQL StatefulSet: %w", err)
		}
		log.FromContext(ctx).Info("Created TPA PostgreSQL StatefulSet")
	}

	// Create PostgreSQL Service
	svc := &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{
			Name:      serviceName,
			Namespace: architectNamespace,
			Labels: map[string]string{
				"app": "rhtpa-postgresql",
			},
		},
		Spec: corev1.ServiceSpec{
			Selector: map[string]string{
				"app": "rhtpa-postgresql",
			},
			Ports: []corev1.ServicePort{
				{
					Name:       "postgresql",
					Port:       5432,
					TargetPort: intstr.FromInt(5432),
				},
			},
			ClusterIP: "None",
		},
	}
	existingSvc := &corev1.Service{}
	if err := r.Get(ctx, client.ObjectKeyFromObject(svc), existingSvc); apierrors.IsNotFound(err) {
		if err := r.Create(ctx, svc); err != nil {
			return "", "", "", "", fmt.Errorf("failed to create TPA PostgreSQL Service: %w", err)
		}
	}

	dbHost := fmt.Sprintf("%s.%s.svc", serviceName, architectNamespace)
	return dbHost, dbName, dbUser, dbPassword, nil
}

func (r *DisconnectedPlatformReconciler) autoExpandPVC(ctx context.Context, pvc *corev1.PersistentVolumeClaim, maxStorageSize string, logger logr.Logger) {
	maxSize := resource.MustParse(maxStorageSize)
	currentCapacity := pvc.Status.Capacity[corev1.ResourceStorage]

	if currentCapacity.Cmp(maxSize) >= 0 {
		return
	}

	// Check usage via pod exec: df on the PostgreSQL data mount
	podList := &corev1.PodList{}
	if err := r.List(ctx, podList,
		client.InNamespace(pvc.Namespace),
		client.MatchingLabels{"app": "rhtpa-postgresql"},
	); err != nil || len(podList.Items) == 0 {
		return
	}

	pod := podList.Items[0]

	// If the pod is crash-looping, expand immediately — likely disk full
	podCrashing := pod.Status.Phase == corev1.PodFailed
	if !podCrashing {
		for _, cs := range pod.Status.ContainerStatuses {
			if cs.State.Waiting != nil && cs.State.Waiting.Reason == "CrashLoopBackOff" {
				podCrashing = true
				break
			}
		}
	}

	pct := 0
	if podCrashing {
		pct = 100
	} else if pod.Status.Phase == corev1.PodRunning {
		config, err := rest.InClusterConfig()
		if err != nil {
			return
		}
		clientset, err := kubernetes.NewForConfig(config)
		if err != nil {
			return
		}

		req := clientset.CoreV1().RESTClient().Post().
			Resource("pods").
			Name(pod.Name).
			Namespace(pod.Namespace).
			SubResource("exec").
			VersionedParams(&corev1.PodExecOptions{
				Container: "postgresql",
				Command:   []string{"df", "--output=pcent", "/var/lib/pgsql/data"},
				Stdout:    true,
			}, scheme.ParameterCodec)

		exec, err := remotecommand.NewSPDYExecutor(config, "POST", req.URL())
		if err != nil {
			return
		}

		var stdout bytes.Buffer
		if err := exec.StreamWithContext(ctx, remotecommand.StreamOptions{Stdout: &stdout}); err != nil {
			return
		}

		lines := strings.Split(strings.TrimSpace(stdout.String()), "\n")
		if len(lines) < 2 {
			return
		}
		pctStr := strings.TrimSpace(strings.TrimSuffix(lines[1], "%"))
		pct, err = strconv.Atoi(pctStr)
		if err != nil {
			return
		}
	} else {
		return
	}

	if pct < 80 {
		return
	}

	// Double the current size, capped at max
	newSize := currentCapacity.DeepCopy()
	newSize.Add(currentCapacity)
	if newSize.Cmp(maxSize) > 0 {
		newSize = maxSize
	}

	logger.Info("Auto-expanding TPA PostgreSQL PVC",
		"currentCapacity", currentCapacity.String(),
		"usage", fmt.Sprintf("%d%%", pct),
		"newSize", newSize.String(),
		"maxSize", maxSize.String(),
	)

	pvc.Spec.Resources.Requests[corev1.ResourceStorage] = newSize
	if err := r.Update(ctx, pvc); err != nil {
		logger.Error(err, "Failed to auto-expand TPA PostgreSQL PVC")
	}
}

func (r *DisconnectedPlatformReconciler) checkKeycloakHealth(ctx context.Context, platform *mirrorv1.DisconnectedPlatform) error {
	cfg := platform.Spec.Connected.RHTAS
	if cfg == nil || cfg.OIDC == nil || cfg.OIDC.Managed == nil || !cfg.OIDC.Managed.Enabled {
		return nil
	}

	// Check if Keycloak resource exists and is ready
	kc := &unstructured.Unstructured{}
	kc.SetGroupVersionKind(keycloakGVK)
	kc.SetName("mirror-operator-keycloak")
	kc.SetNamespace(architectNamespace)

	if err := r.Get(ctx, client.ObjectKeyFromObject(kc), kc); err != nil {
		return fmt.Errorf("Keycloak resource not found: %w", err)
	}

	// Check Keycloak status conditions
	status, found, _ := unstructured.NestedMap(kc.Object, "status")
	if !found {
		return fmt.Errorf("Keycloak status not available yet")
	}

	conditions, found, _ := unstructured.NestedSlice(status, "conditions")
	if !found {
		return fmt.Errorf("Keycloak conditions not available yet")
	}

	// Look for Ready condition
	for _, cond := range conditions {
		condMap, ok := cond.(map[string]interface{})
		if !ok {
			continue
		}
		condType, _, _ := unstructured.NestedString(condMap, "type")
		condStatus, _, _ := unstructured.NestedString(condMap, "status")
		if condType == "Ready" {
			if condStatus == "True" {
				return nil
			}
			message, _, _ := unstructured.NestedString(condMap, "message")
			return fmt.Errorf("Keycloak not ready: %s", message)
		}
	}

	return fmt.Errorf("Keycloak Ready condition not found")
}

func (r *DisconnectedPlatformReconciler) reconcileManagedKeycloak(ctx context.Context, platform *mirrorv1.DisconnectedPlatform) error {
	cfg := platform.Spec.Connected.RHTAS
	if cfg == nil || cfg.OIDC == nil || cfg.OIDC.Managed == nil || !cfg.OIDC.Managed.Enabled {
		return nil
	}

	ingress := &unstructured.Unstructured{}
	ingress.SetGroupVersionKind(schema.GroupVersionKind{
		Group:   "config.openshift.io",
		Version: "v1",
		Kind:    "Ingress",
	})
	ingress.SetName("cluster")
	if err := r.Get(ctx, client.ObjectKeyFromObject(ingress), ingress); err != nil {
		return fmt.Errorf("failed to get cluster ingress: %w", err)
	}
	domain, _, _ := unstructured.NestedString(ingress.Object, "spec", "domain")
	hostname := "keycloak." + domain

	tlsSecretName := "keycloak-tls"
	if cfg.OIDC.Managed.TLSSecret != nil && cfg.OIDC.Managed.TLSSecret.Name != "" {
		tlsSecretName = cfg.OIDC.Managed.TLSSecret.Name
	} else {
		if err := r.ensureKeycloakTLS(ctx, platform, hostname, tlsSecretName); err != nil {
			return fmt.Errorf("failed to ensure Keycloak TLS: %w", err)
		}
		// Wait for cert-manager to issue the certificate and create the secret
		// before creating the Keycloak CR that references it
		tlsSecret := &corev1.Secret{}
		if err := r.Get(ctx, client.ObjectKey{Name: tlsSecretName, Namespace: architectNamespace}, tlsSecret); err != nil {
			if apierrors.IsNotFound(err) {
				return fmt.Errorf("waiting for cert-manager to issue certificate: secret %q not yet available", tlsSecretName)
			}
			return fmt.Errorf("failed to check TLS secret: %w", err)
		}
	}

	// Determine database configuration for Keycloak
	// Note: cfg.Database is for RHTAS/Securesign, not Keycloak
	// Keycloak always uses managed PostgreSQL unless a separate database config is added to the API
	var dbHost, dbName, dbUsername, dbPassword string
	var dbPort int

	// Deploy managed PostgreSQL StatefulSet for Keycloak
	if err := r.ensureManagedPostgreSQL(ctx, platform); err != nil {
		return fmt.Errorf("failed to ensure managed PostgreSQL: %w", err)
	}
	dbHost = "keycloak-postgresql.mirror-operator-system.svc"
	dbName = "keycloak"
	dbPort = 5432
	dbUsername = "keycloak"
	dbPassword = "keycloak-admin-password" // Generated password stored in secret

	// Create database credentials secret
	dbSecret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "keycloak-db-secret",
			Namespace: architectNamespace,
		},
		StringData: map[string]string{
			"username": dbUsername,
			"password": dbPassword,
		},
	}
	existingSecret := &corev1.Secret{}
	if err := r.Get(ctx, client.ObjectKeyFromObject(dbSecret), existingSecret); apierrors.IsNotFound(err) {
		if err := r.Create(ctx, dbSecret); err != nil {
			return fmt.Errorf("failed to create Keycloak database secret: %w", err)
		}
	}

	kc := &unstructured.Unstructured{}
	kc.SetGroupVersionKind(keycloakGVK)
	kc.SetName("mirror-operator-keycloak")
	kc.SetNamespace(architectNamespace)

	kcSpec := map[string]interface{}{
		"instances": int64(1),
		"hostname": map[string]interface{}{
			"hostname": hostname,
		},
		"http": map[string]interface{}{
			"tlsSecret": tlsSecretName,
		},
		"additionalOptions": []interface{}{
			map[string]interface{}{
				"name":  "KEYCLOAK_ADMIN",
				"value": "admin",
			},
			map[string]interface{}{
				"name": "KEYCLOAK_ADMIN_PASSWORD",
				"secret": map[string]interface{}{
					"name": "mirror-operator-keycloak-initial-admin",
					"key":  "password",
				},
			},
			map[string]interface{}{
				"name":  "truststore-paths",
				"value": clusterCAFilePath,
			},
		},
		"db": map[string]interface{}{
			"vendor":   "postgres",
			"host":     dbHost,
			"port":     int64(dbPort),
			"database": dbName,
			"usernameSecret": map[string]interface{}{
				"name": "keycloak-db-secret",
				"key":  "username",
			},
			"passwordSecret": map[string]interface{}{
				"name": "keycloak-db-secret",
				"key":  "password",
			},
		},
		"unsupported": map[string]interface{}{
			"podTemplate": map[string]interface{}{
				"spec": map[string]interface{}{
					"containers": []interface{}{
						map[string]interface{}{
							"volumeMounts": []interface{}{
								map[string]interface{}{
									"name":      clusterCAVolumeName,
									"mountPath": clusterCAMountPath,
									"readOnly":  true,
								},
							},
						},
					},
					"volumes": []interface{}{
						map[string]interface{}{
							"name": clusterCAVolumeName,
							"configMap": map[string]interface{}{
								"name":     clusterCABundleName,
								"optional": true,
							},
						},
					},
				},
			},
		},
	}

	if err := r.Get(ctx, client.ObjectKeyFromObject(kc), kc); err != nil {
		if !apierrors.IsNotFound(err) {
			return err
		}

		kc.Object["spec"] = kcSpec
		if err := r.Create(ctx, kc); err != nil {
			return fmt.Errorf("failed to create Keycloak: %w", err)
		}
	} else {
		// Update existing Keycloak to ensure correct database config
		kc.Object["spec"] = kcSpec
		if err := r.Update(ctx, kc); err != nil {
			return fmt.Errorf("failed to update Keycloak: %w", err)
		}
	}

	realmName := cfg.OIDC.Managed.Realm
	if realmName == "" {
		realmName = "trusted-artifact-signer"
	}

	// Wait for Keycloak to be ready before configuring via API
	kcReady := false
	kcStatus, found, _ := unstructured.NestedMap(kc.Object, "status")
	if found {
		conditions, found, _ := unstructured.NestedSlice(kcStatus, "conditions")
		if found {
			for _, cond := range conditions {
				condMap, ok := cond.(map[string]interface{})
				if !ok {
					continue
				}
				condType, _, _ := unstructured.NestedString(condMap, "type")
				condStatus, _, _ := unstructured.NestedString(condMap, "status")
				if condType == "Ready" && condStatus == "True" {
					kcReady = true
					break
				}
			}
		}
	}

	if !kcReady {
		log.FromContext(ctx).Info("Keycloak not ready yet, will retry")
		return nil
	}

	// Configure realm and client via API instead of KeycloakRealmImport
	if err := r.configureKeycloakRealmAndClient(ctx, hostname, realmName, "trusted-artifact-signer"); err != nil {
		return fmt.Errorf("failed to configure Keycloak realm and client: %w", err)
	}

	// Configure OpenShift OAuth as identity provider for all realms
	if err := r.configureOpenShiftOAuth(ctx, hostname); err != nil {
		log.FromContext(ctx).Error(err, "failed to configure OpenShift OAuth")
		// Don't fail reconciliation, just log the error
	}

	// Skip KeycloakRealmImport - we manage directly via API
	// Delete any existing realm import to clean up
	realm := &unstructured.Unstructured{}
	realm.SetGroupVersionKind(keycloakRealmGVK)
	realm.SetName("mirror-operator-keycloak-realm")
	realm.SetNamespace(architectNamespace)

	if err := r.Get(ctx, client.ObjectKeyFromObject(realm), realm); err == nil {
		// Realm import exists, delete it
		if err := r.Delete(ctx, realm); err != nil && !apierrors.IsNotFound(err) {
			log.FromContext(ctx).Error(err, "failed to delete KeycloakRealmImport")
		}
	}

	// Remove the old realm import creation code
	/*
		if err := r.Get(ctx, client.ObjectKeyFromObject(realm), realm); err != nil {
			if !apierrors.IsNotFound(err) {
				return err
			}

			realmSpec := map[string]interface{}{
				"keycloakCRName": "mirror-operator-keycloak",
				"realm": map[string]interface{}{
					"realm":       realmName,
					"enabled":     true,
					"displayName": "Trusted Artifact Signer",
					"clients": []interface{}{
						map[string]interface{}{
							"clientId":                  "trusted-artifact-signer",
							"enabled":                   true,
							"publicClient":              false,
							"serviceAccountsEnabled":    true,
							"directAccessGrantsEnabled": true,
							"standardFlowEnabled":       true,
							"redirectUris":              []interface{}{"*"},
							"webOrigins":                []interface{}{"*"},
							"defaultClientScopes":       []interface{}{"email", "profile"},
							"optionalClientScopes":      []interface{}{},
						},
						map[string]interface{}{
							"clientId":                  "trusted-artifact-signer",
							"enabled":                   true,
							"publicClient":              false,
							"serviceAccountsEnabled":    true,
							"directAccessGrantsEnabled": true,
							"standardFlowEnabled":       false,
							"redirectUris":              []interface{}{},
							"webOrigins":                []interface{}{},
							"defaultClientScopes":       []interface{}{"email", "profile"},
							"optionalClientScopes":      []interface{}{},
							"protocolMappers": []interface{}{
								map[string]interface{}{
									"name":            "email-mapper",
									"protocol":        "openid-connect",
									"protocolMapper":  "oidc-hardcoded-claim-mapper",
									"consentRequired": false,
									"config": map[string]interface{}{
										"claim.name":           "email",
										"claim.value":          "service-account-trusted-artifact-signer@keycloak.local",
										"id.token.claim":       "true",
										"access.token.claim":   "true",
										"userinfo.token.claim": "true",
										"jsonType.label":       "String",
									},
								},
								map[string]interface{}{
									"name":            "email-verified-mapper",
									"protocol":        "openid-connect",
									"protocolMapper":  "oidc-hardcoded-claim-mapper",
									"consentRequired": false,
									"config": map[string]interface{}{
										"claim.name":           "email_verified",
										"claim.value":          "true",
										"id.token.claim":       "true",
										"access.token.claim":   "true",
										"userinfo.token.claim": "true",
										"jsonType.label":       "boolean",
									},
								},
							},
						},
					},
				},
			}

			realm.Object["spec"] = realmSpec

			if err := r.Create(ctx, realm); err != nil {
				return fmt.Errorf("failed to create KeycloakRealmImport: %w", err)
			}
		} else {
			// Realm import exists - check if it's done and update client secret
			conditions, _, _ := unstructured.NestedSlice(realm.Object, "status", "conditions")
			done := false
			for _, cond := range conditions {
				condMap := cond.(map[string]interface{})
				if condMap["type"] == "Done" && condMap["status"] == "True" {
					done = true
					break
				}
			}

			if done {
				// Retrieve the actual client secret from Keycloak and update the OIDC secret
				if err := r.updateKeycloakClientSecret(ctx, hostname, "trusted-artifact-signer", realmName); err != nil {
					log.FromContext(ctx).Error(err, "failed to update Keycloak client secret")
				}

				// Configure email protocol mapper for service account tokens
				if err := r.configureKeycloakEmailMapper(ctx, hostname, "trusted-artifact-signer", realmName); err != nil {
					log.FromContext(ctx).Error(err, "failed to configure Keycloak email mapper")
				}
			}
		}
	*/

	return nil
}

func (r *DisconnectedPlatformReconciler) ensureManagedPostgreSQL(ctx context.Context, platform *mirrorv1.DisconnectedPlatform) error {
	// Create PostgreSQL StatefulSet for Keycloak persistence
	pvcName := "keycloak-postgresql-data"

	// Create PVC
	pvc := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name:      pvcName,
			Namespace: architectNamespace,
			Labels: map[string]string{
				"app": "keycloak-postgresql",
			},
		},
		Spec: corev1.PersistentVolumeClaimSpec{
			AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
			Resources: corev1.VolumeResourceRequirements{
				Requests: corev1.ResourceList{
					corev1.ResourceStorage: resource.MustParse("5Gi"),
				},
			},
		},
	}
	existingPVC := &corev1.PersistentVolumeClaim{}
	if err := r.Get(ctx, client.ObjectKeyFromObject(pvc), existingPVC); apierrors.IsNotFound(err) {
		if err := r.Create(ctx, pvc); err != nil {
			return fmt.Errorf("failed to create PostgreSQL PVC: %w", err)
		}
	}

	// Create PostgreSQL StatefulSet
	sts := &appsv1.StatefulSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "keycloak-postgresql",
			Namespace: architectNamespace,
			Labels: map[string]string{
				"app": "keycloak-postgresql",
			},
		},
		Spec: appsv1.StatefulSetSpec{
			ServiceName: "keycloak-postgresql",
			Replicas:    func() *int32 { r := int32(1); return &r }(),
			Selector: &metav1.LabelSelector{
				MatchLabels: map[string]string{
					"app": "keycloak-postgresql",
				},
			},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels: map[string]string{
						"app": "keycloak-postgresql",
					},
				},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{
						{
							Name:  "postgresql",
							Image: "registry.redhat.io/rhel9/postgresql-15:latest",
							Env: []corev1.EnvVar{
								{Name: "POSTGRESQL_USER", Value: "keycloak"},
								{Name: "POSTGRESQL_PASSWORD", Value: "keycloak-admin-password"},
								{Name: "POSTGRESQL_DATABASE", Value: "keycloak"},
							},
							Ports: []corev1.ContainerPort{
								{ContainerPort: 5432, Name: "postgresql"},
							},
							VolumeMounts: []corev1.VolumeMount{
								{Name: "data", MountPath: "/var/lib/pgsql/data"},
							},
						},
					},
					Volumes: []corev1.Volume{
						{
							Name: "data",
							VolumeSource: corev1.VolumeSource{
								PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{
									ClaimName: pvcName,
								},
							},
						},
					},
				},
			},
		},
	}
	existingSts := &appsv1.StatefulSet{}
	if err := r.Get(ctx, client.ObjectKeyFromObject(sts), existingSts); apierrors.IsNotFound(err) {
		if err := r.Create(ctx, sts); err != nil {
			return fmt.Errorf("failed to create PostgreSQL StatefulSet: %w", err)
		}
	}

	// Create PostgreSQL Service
	svc := &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "keycloak-postgresql",
			Namespace: architectNamespace,
			Labels: map[string]string{
				"app": "keycloak-postgresql",
			},
		},
		Spec: corev1.ServiceSpec{
			Selector: map[string]string{
				"app": "keycloak-postgresql",
			},
			Ports: []corev1.ServicePort{
				{
					Name:       "postgresql",
					Port:       5432,
					TargetPort: intstr.FromInt(5432),
				},
			},
			ClusterIP: "None",
		},
	}
	existingSvc := &corev1.Service{}
	if err := r.Get(ctx, client.ObjectKeyFromObject(svc), existingSvc); apierrors.IsNotFound(err) {
		if err := r.Create(ctx, svc); err != nil {
			return fmt.Errorf("failed to create PostgreSQL Service: %w", err)
		}
	}

	return nil
}

func (r *DisconnectedPlatformReconciler) configureKeycloakEmailMapper(ctx context.Context, keycloakHost, clientID, realmName string) error {
	// Get admin credentials
	adminSecret := &corev1.Secret{}
	if err := r.Get(ctx, client.ObjectKey{Name: "mirror-operator-keycloak-initial-admin", Namespace: architectNamespace}, adminSecret); err != nil {
		return fmt.Errorf("failed to get admin secret: %w", err)
	}
	adminPassword := string(adminSecret.Data["password"])

	// Create HTTP client that skips TLS verification
	httpClient := &http.Client{
		Transport: &http.Transport{
			TLSClientConfig: &tls.Config{InsecureSkipVerify: true},
		},
		Timeout: 30 * time.Second,
	}

	// Get admin access token
	tokenURL := fmt.Sprintf("https://%s/realms/master/protocol/openid-connect/token", keycloakHost)
	tokenData := url.Values{}
	tokenData.Set("username", "admin")
	tokenData.Set("password", adminPassword)
	tokenData.Set("grant_type", "password")
	tokenData.Set("client_id", "admin-cli")

	tokenResp, err := httpClient.PostForm(tokenURL, tokenData)
	if err != nil {
		return fmt.Errorf("failed to get admin token: %w", err)
	}
	defer tokenResp.Body.Close()

	tokenBody, _ := io.ReadAll(tokenResp.Body)
	if tokenResp.StatusCode != http.StatusOK {
		return fmt.Errorf("failed to get admin token: status %d, body: %s", tokenResp.StatusCode, string(tokenBody))
	}

	var tokenResult map[string]interface{}
	if err := json.Unmarshal(tokenBody, &tokenResult); err != nil {
		return fmt.Errorf("failed to decode token response: %w, body: %s", err, string(tokenBody))
	}

	adminToken, ok := tokenResult["access_token"].(string)
	if !ok {
		return fmt.Errorf("no access_token in response: %v", tokenResult)
	}

	// Get client UUID
	clientsURL := fmt.Sprintf("https://%s/admin/realms/%s/clients?clientId=%s", keycloakHost, realmName, clientID)
	req, _ := http.NewRequest("GET", clientsURL, nil)
	req.Header.Set("Authorization", "Bearer "+adminToken)

	clientsResp, err := httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("failed to get clients: %w", err)
	}
	defer clientsResp.Body.Close()

	var clients []map[string]interface{}
	if err := json.NewDecoder(clientsResp.Body).Decode(&clients); err != nil {
		return fmt.Errorf("failed to decode clients response: %w", err)
	}

	if len(clients) == 0 {
		return fmt.Errorf("client %s not found", clientID)
	}

	clientUUID, ok := clients[0]["id"].(string)
	if !ok {
		return fmt.Errorf("no id in client response")
	}

	// Check if email mapper already exists
	mappersURL := fmt.Sprintf("https://%s/admin/realms/%s/clients/%s/protocol-mappers/models", keycloakHost, realmName, clientUUID)
	req, _ = http.NewRequest("GET", mappersURL, nil)
	req.Header.Set("Authorization", "Bearer "+adminToken)

	mappersResp, err := httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("failed to get protocol mappers: %w", err)
	}
	defer mappersResp.Body.Close()

	var mappers []map[string]interface{}
	if err := json.NewDecoder(mappersResp.Body).Decode(&mappers); err != nil {
		return fmt.Errorf("failed to decode mappers response: %w", err)
	}

	// Check if mappers already exist
	hasEmailMapper := false
	hasEmailVerifiedMapper := false
	hasAudienceMapper := false
	for _, mapper := range mappers {
		if name, ok := mapper["name"].(string); ok {
			if name == "email-mapper" {
				hasEmailMapper = true
			}
			if name == "email-verified-mapper" {
				hasEmailVerifiedMapper = true
			}
			if name == "audience-mapper" {
				hasAudienceMapper = true
			}
		}
	}

	// Add email protocol mapper if missing
	if !hasEmailMapper {
		mapperConfig := map[string]interface{}{
			"name":            "email-mapper",
			"protocol":        "openid-connect",
			"protocolMapper":  "oidc-hardcoded-claim-mapper",
			"consentRequired": false,
			"config": map[string]interface{}{
				"claim.name":           "email",
				"claim.value":          "service-account-sigstore@keycloak.local",
				"id.token.claim":       "true",
				"access.token.claim":   "true",
				"userinfo.token.claim": "true",
				"jsonType.label":       "String",
			},
		}

		mapperJSON, _ := json.Marshal(mapperConfig)
		req, _ = http.NewRequest("POST", mappersURL, bytes.NewBuffer(mapperJSON))
		req.Header.Set("Authorization", "Bearer "+adminToken)
		req.Header.Set("Content-Type", "application/json")

		mapperResp, err := httpClient.Do(req)
		if err != nil {
			return fmt.Errorf("failed to create email protocol mapper: %w", err)
		}
		defer mapperResp.Body.Close()

		if mapperResp.StatusCode != http.StatusCreated && mapperResp.StatusCode != http.StatusNoContent {
			body, _ := io.ReadAll(mapperResp.Body)
			return fmt.Errorf("failed to create email protocol mapper: status %d, body: %s", mapperResp.StatusCode, string(body))
		}
	}

	// Add email_verified protocol mapper if missing
	if !hasEmailVerifiedMapper {
		mapperConfig := map[string]interface{}{
			"name":            "email-verified-mapper",
			"protocol":        "openid-connect",
			"protocolMapper":  "oidc-hardcoded-claim-mapper",
			"consentRequired": false,
			"config": map[string]interface{}{
				"claim.name":           "email_verified",
				"claim.value":          "true",
				"id.token.claim":       "true",
				"access.token.claim":   "true",
				"userinfo.token.claim": "true",
				"jsonType.label":       "boolean",
			},
		}

		mapperJSON, _ := json.Marshal(mapperConfig)
		req, _ = http.NewRequest("POST", mappersURL, bytes.NewBuffer(mapperJSON))
		req.Header.Set("Authorization", "Bearer "+adminToken)
		req.Header.Set("Content-Type", "application/json")

		mapperResp, err := httpClient.Do(req)
		if err != nil {
			return fmt.Errorf("failed to create email_verified protocol mapper: %w", err)
		}
		defer mapperResp.Body.Close()

		if mapperResp.StatusCode != http.StatusCreated && mapperResp.StatusCode != http.StatusNoContent {
			body, _ := io.ReadAll(mapperResp.Body)
			return fmt.Errorf("failed to create email_verified protocol mapper: status %d, body: %s", mapperResp.StatusCode, string(body))
		}
	}

	// Add audience protocol mapper if missing
	if !hasAudienceMapper {
		mapperConfig := map[string]interface{}{
			"name":            "audience-mapper",
			"protocol":        "openid-connect",
			"protocolMapper":  "oidc-audience-mapper",
			"consentRequired": false,
			"config": map[string]interface{}{
				"included.client.audience": "trusted-artifact-signer",
				"id.token.claim":           "false",
				"access.token.claim":       "true",
			},
		}

		mapperJSON, _ := json.Marshal(mapperConfig)
		req, _ = http.NewRequest("POST", mappersURL, bytes.NewBuffer(mapperJSON))
		req.Header.Set("Authorization", "Bearer "+adminToken)
		req.Header.Set("Content-Type", "application/json")

		mapperResp, err := httpClient.Do(req)
		if err != nil {
			return fmt.Errorf("failed to create audience protocol mapper: %w", err)
		}
		defer mapperResp.Body.Close()

		if mapperResp.StatusCode != http.StatusCreated && mapperResp.StatusCode != http.StatusNoContent {
			body, _ := io.ReadAll(mapperResp.Body)
			return fmt.Errorf("failed to create audience protocol mapper: status %d, body: %s", mapperResp.StatusCode, string(body))
		}
	}

	return nil
}

func (r *DisconnectedPlatformReconciler) configureKeycloakRealmAndClient(ctx context.Context, keycloakHost, realmName, clientID string) error {
	// Get admin credentials
	adminSecret := &corev1.Secret{}
	if err := r.Get(ctx, client.ObjectKey{Name: "mirror-operator-keycloak-initial-admin", Namespace: architectNamespace}, adminSecret); err != nil {
		return fmt.Errorf("failed to get admin secret: %w", err)
	}
	adminPassword := string(adminSecret.Data["password"])

	// Create HTTP client
	httpClient := &http.Client{
		Transport: &http.Transport{
			TLSClientConfig: &tls.Config{InsecureSkipVerify: true},
		},
		Timeout: 30 * time.Second,
	}

	// Get admin token
	tokenURL := fmt.Sprintf("https://%s/realms/master/protocol/openid-connect/token", keycloakHost)
	tokenData := url.Values{}
	tokenData.Set("username", "admin")
	tokenData.Set("password", adminPassword)
	tokenData.Set("grant_type", "password")
	tokenData.Set("client_id", "admin-cli")

	tokenResp, err := httpClient.PostForm(tokenURL, tokenData)
	if err != nil {
		return fmt.Errorf("failed to get admin token: %w", err)
	}
	defer tokenResp.Body.Close()

	tokenBody, _ := io.ReadAll(tokenResp.Body)
	if tokenResp.StatusCode != http.StatusOK {
		return fmt.Errorf("failed to get admin token: status %d, body: %s", tokenResp.StatusCode, string(tokenBody))
	}

	var tokenResult map[string]interface{}
	if err := json.Unmarshal(tokenBody, &tokenResult); err != nil {
		return fmt.Errorf("failed to decode token response: %w", err)
	}

	adminToken, ok := tokenResult["access_token"].(string)
	if !ok {
		return fmt.Errorf("no access_token in response: %v", tokenResult)
	}

	// Create realm if it doesn't exist
	realmsURL := fmt.Sprintf("https://%s/admin/realms", keycloakHost)
	req, _ := http.NewRequest("GET", realmsURL, nil)
	req.Header.Set("Authorization", "Bearer "+adminToken)

	resp, err := httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("failed to list realms: %w", err)
	}
	defer resp.Body.Close()

	var realms []map[string]interface{}
	json.NewDecoder(resp.Body).Decode(&realms)

	realmExists := false
	for _, realm := range realms {
		if realm["realm"] == realmName {
			realmExists = true
			break
		}
	}

	if !realmExists {
		// Create realm
		realmConfig := map[string]interface{}{
			"realm":       realmName,
			"enabled":     true,
			"displayName": "Trusted Artifact Signer",
		}
		realmJSON, _ := json.Marshal(realmConfig)
		req, _ = http.NewRequest("POST", realmsURL, bytes.NewBuffer(realmJSON))
		req.Header.Set("Authorization", "Bearer "+adminToken)
		req.Header.Set("Content-Type", "application/json")

		resp, err = httpClient.Do(req)
		if err != nil {
			return fmt.Errorf("failed to create realm: %w", err)
		}
		defer resp.Body.Close()

		if resp.StatusCode != http.StatusCreated {
			body, _ := io.ReadAll(resp.Body)
			return fmt.Errorf("failed to create realm: status %d, body: %s", resp.StatusCode, string(body))
		}
		log.FromContext(ctx).Info("Created Keycloak realm", "realm", realmName)
	}

	// Get client UUID or create client
	clientsURL := fmt.Sprintf("https://%s/admin/realms/%s/clients?clientId=%s", keycloakHost, realmName, clientID)
	req, _ = http.NewRequest("GET", clientsURL, nil)
	req.Header.Set("Authorization", "Bearer "+adminToken)

	resp, err = httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("failed to get client: %w", err)
	}
	defer resp.Body.Close()

	var clients []map[string]interface{}
	json.NewDecoder(resp.Body).Decode(&clients)

	var clientUUID string
	if len(clients) == 0 {
		// Create client
		clientConfig := map[string]interface{}{
			"clientId":                  clientID,
			"enabled":                   true,
			"publicClient":              false,
			"serviceAccountsEnabled":    true,
			"directAccessGrantsEnabled": true,
			"standardFlowEnabled":       false,
			"redirectUris":              []string{},
			"webOrigins":                []string{},
			"defaultClientScopes":       []string{"email", "profile"},
			"optionalClientScopes":      []string{},
		}
		clientJSON, _ := json.Marshal(clientConfig)

		createClientURL := fmt.Sprintf("https://%s/admin/realms/%s/clients", keycloakHost, realmName)
		req, _ = http.NewRequest("POST", createClientURL, bytes.NewBuffer(clientJSON))
		req.Header.Set("Authorization", "Bearer "+adminToken)
		req.Header.Set("Content-Type", "application/json")

		resp, err = httpClient.Do(req)
		if err != nil {
			return fmt.Errorf("failed to create client: %w", err)
		}
		defer resp.Body.Close()

		if resp.StatusCode != http.StatusCreated {
			body, _ := io.ReadAll(resp.Body)
			return fmt.Errorf("failed to create client: status %d, body: %s", resp.StatusCode, string(body))
		}

		// Get the created client's UUID from Location header
		location := resp.Header.Get("Location")
		parts := bytes.Split([]byte(location), []byte("/"))
		clientUUID = string(parts[len(parts)-1])
		log.FromContext(ctx).Info("Created Keycloak client", "client", clientID, "uuid", clientUUID)
	} else {
		clientUUID = clients[0]["id"].(string)
	}

	// Configure protocol mappers
	mappersURL := fmt.Sprintf("https://%s/admin/realms/%s/clients/%s/protocol-mappers/models", keycloakHost, realmName, clientUUID)

	// Get existing mappers on the client
	req, _ = http.NewRequest("GET", mappersURL, nil)
	req.Header.Set("Authorization", "Bearer "+adminToken)

	resp, err = httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("failed to get protocol mappers: %w", err)
	}
	defer resp.Body.Close()

	var clientMappers []map[string]interface{}
	json.NewDecoder(resp.Body).Decode(&clientMappers)

	hasEmailMapper := false
	emailVerifiedMapperID := ""
	emailVerifiedMapperCorrect := false
	for _, mapper := range clientMappers {
		if name, ok := mapper["name"].(string); ok {
			if name == "email-mapper" {
				hasEmailMapper = true
			}
			if name == "email-verified-mapper" {
				if id, ok := mapper["id"].(string); ok {
					emailVerifiedMapperID = id
				}
				// Check if it has the correct config (jsonType.label must be "boolean")
				if config, ok := mapper["config"].(map[string]interface{}); ok {
					if jsonType, ok := config["jsonType.label"].(string); ok && jsonType == "boolean" {
						emailVerifiedMapperCorrect = true
					}
				}
			}
		}
	}

	// Add email mapper if missing
	if !hasEmailMapper {
		mapperConfig := map[string]interface{}{
			"name":            "email-mapper",
			"protocol":        "openid-connect",
			"protocolMapper":  "oidc-hardcoded-claim-mapper",
			"consentRequired": false,
			"config": map[string]interface{}{
				"claim.name":           "email",
				"claim.value":          fmt.Sprintf("service-account-%s@keycloak.local", clientID),
				"id.token.claim":       "true",
				"access.token.claim":   "true",
				"userinfo.token.claim": "true",
				"jsonType.label":       "String",
			},
		}
		mapperJSON, _ := json.Marshal(mapperConfig)
		req, _ = http.NewRequest("POST", mappersURL, bytes.NewBuffer(mapperJSON))
		req.Header.Set("Authorization", "Bearer "+adminToken)
		req.Header.Set("Content-Type", "application/json")

		resp, err = httpClient.Do(req)
		if err != nil {
			return fmt.Errorf("failed to create email mapper: %w", err)
		}
		defer resp.Body.Close()

		if resp.StatusCode != http.StatusCreated && resp.StatusCode != http.StatusNoContent {
			body, _ := io.ReadAll(resp.Body)
			return fmt.Errorf("failed to create email mapper: status %d, body: %s", resp.StatusCode, string(body))
		}
		log.FromContext(ctx).Info("Created email mapper", "client", clientID)
	}

	// Fix email_verified mapper if it exists with wrong config or create if missing
	if emailVerifiedMapperID != "" && !emailVerifiedMapperCorrect {
		// Delete the incorrect mapper
		deleteURL := fmt.Sprintf("https://%s/admin/realms/%s/clients/%s/protocol-mappers/models/%s",
			keycloakHost, realmName, clientUUID, emailVerifiedMapperID)
		req, _ = http.NewRequest("DELETE", deleteURL, nil)
		req.Header.Set("Authorization", "Bearer "+adminToken)

		resp, err = httpClient.Do(req)
		if err != nil {
			return fmt.Errorf("failed to delete incorrect email_verified mapper: %w", err)
		}
		defer resp.Body.Close()
		log.FromContext(ctx).Info("Deleted incorrect email_verified mapper", "client", clientID)
	}

	// Create email_verified mapper if it doesn't exist or was just deleted
	if emailVerifiedMapperID == "" || !emailVerifiedMapperCorrect {
		mapperConfig := map[string]interface{}{
			"name":           "email-verified-mapper",
			"protocol":       "openid-connect",
			"protocolMapper": "oidc-hardcoded-claim-mapper",
			"config": map[string]interface{}{
				"claim.name":           "email_verified",
				"claim.value":          "true",
				"jsonType.label":       "boolean",
				"id.token.claim":       "true",
				"access.token.claim":   "true",
				"userinfo.token.claim": "true",
			},
		}
		mapperJSON, _ := json.Marshal(mapperConfig)
		req, _ = http.NewRequest("POST", mappersURL, bytes.NewBuffer(mapperJSON))
		req.Header.Set("Authorization", "Bearer "+adminToken)
		req.Header.Set("Content-Type", "application/json")

		resp, err = httpClient.Do(req)
		if err != nil {
			return fmt.Errorf("failed to create email_verified mapper: %w", err)
		}
		defer resp.Body.Close()

		if resp.StatusCode != http.StatusCreated && resp.StatusCode != http.StatusNoContent {
			body, _ := io.ReadAll(resp.Body)
			return fmt.Errorf("failed to create email_verified mapper: status %d, body: %s", resp.StatusCode, string(body))
		}
		log.FromContext(ctx).Info("Created email_verified mapper on client", "client", clientID)
	}

	// Create a client scope for email_verified that works with service accounts
	if err := r.ensureEmailVerifiedClientScope(ctx, keycloakHost, clientID, realmName, clientUUID, adminToken, httpClient); err != nil {
		log.FromContext(ctx).Error(err, "Failed to ensure email_verified client scope")
		// Don't fail the whole reconciliation, just log it
	}

	// Retrieve and store the client secret
	return r.updateKeycloakClientSecret(ctx, keycloakHost, clientID, realmName)
}

func (r *DisconnectedPlatformReconciler) ensureEmailVerifiedClientScope(ctx context.Context, keycloakHost, clientID, realmName, clientUUID, adminToken string, httpClient *http.Client) error {
	// Create a dedicated client scope for email_verified claim that applies to service account tokens
	scopeName := "email-verified-scope"

	// Check if client scope exists
	clientScopesURL := fmt.Sprintf("https://%s/admin/realms/%s/client-scopes", keycloakHost, realmName)
	req, _ := http.NewRequest("GET", clientScopesURL, nil)
	req.Header.Set("Authorization", "Bearer "+adminToken)

	resp, err := httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("failed to get client scopes: %w", err)
	}
	defer resp.Body.Close()

	var clientScopes []map[string]interface{}
	json.NewDecoder(resp.Body).Decode(&clientScopes)

	scopeID := ""
	for _, scope := range clientScopes {
		if name, ok := scope["name"].(string); ok && name == scopeName {
			scopeID = scope["id"].(string)
			break
		}
	}

	// Create client scope if it doesn't exist
	if scopeID == "" {
		scopeConfig := map[string]interface{}{
			"name":        scopeName,
			"description": "Email verified claim for service account tokens",
			"protocol":    "openid-connect",
			"attributes": map[string]interface{}{
				"include.in.token.scope": "true",
			},
		}
		scopeJSON, _ := json.Marshal(scopeConfig)
		req, _ = http.NewRequest("POST", clientScopesURL, bytes.NewBuffer(scopeJSON))
		req.Header.Set("Authorization", "Bearer "+adminToken)
		req.Header.Set("Content-Type", "application/json")

		resp, err = httpClient.Do(req)
		if err != nil {
			return fmt.Errorf("failed to create client scope: %w", err)
		}
		defer resp.Body.Close()

		if resp.StatusCode != http.StatusCreated {
			body, _ := io.ReadAll(resp.Body)
			return fmt.Errorf("failed to create client scope: status %d, body: %s", resp.StatusCode, string(body))
		}

		// Get the created scope ID from Location header
		location := resp.Header.Get("Location")
		parts := bytes.Split([]byte(location), []byte("/"))
		scopeID = string(parts[len(parts)-1])
		log.FromContext(ctx).Info("Created email_verified client scope", "scopeID", scopeID)
	}

	// Add email and email_verified mappers to the client scope
	scopeMappersURL := fmt.Sprintf("https://%s/admin/realms/%s/client-scopes/%s/protocol-mappers/models",
		keycloakHost, realmName, scopeID)

	// Check if mappers already exist
	req, _ = http.NewRequest("GET", scopeMappersURL, nil)
	req.Header.Set("Authorization", "Bearer "+adminToken)

	resp, err = httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("failed to get scope mappers: %w", err)
	}
	defer resp.Body.Close()

	var scopeMappers []map[string]interface{}
	json.NewDecoder(resp.Body).Decode(&scopeMappers)

	hasEmailMapper := false
	hasEmailVerifiedMapper := false
	for _, mapper := range scopeMappers {
		if name, ok := mapper["name"].(string); ok {
			if name == "email-scope-mapper" {
				hasEmailMapper = true
			} else if name == "email-verified-scope-mapper" {
				hasEmailVerifiedMapper = true
			}
		}
	}

	// Create email mapper if it doesn't exist
	if !hasEmailMapper {
		emailMapperConfig := map[string]interface{}{
			"name":           "email-scope-mapper",
			"protocol":       "openid-connect",
			"protocolMapper": "oidc-hardcoded-claim-mapper",
			"config": map[string]interface{}{
				"claim.name":           "email",
				"claim.value":          "service-account-trusted-artifact-signer@keycloak.local",
				"jsonType.label":       "String",
				"id.token.claim":       "true",
				"access.token.claim":   "true",
				"userinfo.token.claim": "true",
			},
		}
		emailMapperJSON, _ := json.Marshal(emailMapperConfig)
		req, _ = http.NewRequest("POST", scopeMappersURL, bytes.NewBuffer(emailMapperJSON))
		req.Header.Set("Authorization", "Bearer "+adminToken)
		req.Header.Set("Content-Type", "application/json")

		resp, err = httpClient.Do(req)
		if err != nil {
			return fmt.Errorf("failed to create email scope mapper: %w", err)
		}
		defer resp.Body.Close()

		if resp.StatusCode != http.StatusCreated && resp.StatusCode != http.StatusNoContent {
			body, _ := io.ReadAll(resp.Body)
			return fmt.Errorf("failed to create email scope mapper: status %d, body: %s", resp.StatusCode, string(body))
		}
		log.FromContext(ctx).Info("Created email mapper in client scope")
	}

	// Create email_verified mapper if it doesn't exist
	if !hasEmailVerifiedMapper {
		mapperConfig := map[string]interface{}{
			"name":           "email-verified-scope-mapper",
			"protocol":       "openid-connect",
			"protocolMapper": "oidc-hardcoded-claim-mapper",
			"config": map[string]interface{}{
				"claim.name":           "email_verified",
				"claim.value":          "true",
				"jsonType.label":       "boolean",
				"id.token.claim":       "true",
				"access.token.claim":   "true",
				"userinfo.token.claim": "true",
			},
		}
		mapperJSON, _ := json.Marshal(mapperConfig)
		req, _ = http.NewRequest("POST", scopeMappersURL, bytes.NewBuffer(mapperJSON))
		req.Header.Set("Authorization", "Bearer "+adminToken)
		req.Header.Set("Content-Type", "application/json")

		resp, err = httpClient.Do(req)
		if err != nil {
			return fmt.Errorf("failed to create scope mapper: %w", err)
		}
		defer resp.Body.Close()

		if resp.StatusCode != http.StatusCreated && resp.StatusCode != http.StatusNoContent {
			body, _ := io.ReadAll(resp.Body)
			return fmt.Errorf("failed to create scope mapper: status %d, body: %s", resp.StatusCode, string(body))
		}
		log.FromContext(ctx).Info("Created email_verified mapper in client scope")
	}

	// Remove the built-in "email" client scope to prevent it from overriding our hardcoded email_verified claim
	// The built-in email scope has a user-attribute mapper that doesn't work for service accounts
	builtinEmailScopeID, err := r.getClientScopeIDByName(ctx, keycloakHost, realmName, "email", adminToken, httpClient)
	if err == nil && builtinEmailScopeID != "" {
		removeEmailScopeURL := fmt.Sprintf("https://%s/admin/realms/%s/clients/%s/default-client-scopes/%s",
			keycloakHost, realmName, clientUUID, builtinEmailScopeID)
		req, _ = http.NewRequest("DELETE", removeEmailScopeURL, nil)
		req.Header.Set("Authorization", "Bearer "+adminToken)

		resp, err = httpClient.Do(req)
		if err == nil {
			defer resp.Body.Close()
			if resp.StatusCode == http.StatusNoContent || resp.StatusCode == http.StatusOK || resp.StatusCode == http.StatusNotFound {
				log.FromContext(ctx).Info("Removed built-in email client scope from client", "client", clientID)
			}
		}
	}

	// Assign the client scope to the client as a default scope
	assignScopeURL := fmt.Sprintf("https://%s/admin/realms/%s/clients/%s/default-client-scopes/%s",
		keycloakHost, realmName, clientUUID, scopeID)
	req, _ = http.NewRequest("PUT", assignScopeURL, nil)
	req.Header.Set("Authorization", "Bearer "+adminToken)

	resp, err = httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("failed to assign client scope: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusNoContent && resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusCreated {
		body, _ := io.ReadAll(resp.Body)
		// Don't fail if already assigned
		if resp.StatusCode != http.StatusConflict {
			return fmt.Errorf("failed to assign client scope: status %d, body: %s", resp.StatusCode, string(body))
		}
	}

	log.FromContext(ctx).Info("Assigned email_verified client scope to client", "client", clientID, "scope", scopeName)
	return nil
}

func (r *DisconnectedPlatformReconciler) getClientScopeIDByName(ctx context.Context, keycloakHost, realmName, scopeName, adminToken string, httpClient *http.Client) (string, error) {
	clientScopesURL := fmt.Sprintf("https://%s/admin/realms/%s/client-scopes", keycloakHost, realmName)
	req, _ := http.NewRequest("GET", clientScopesURL, nil)
	req.Header.Set("Authorization", "Bearer "+adminToken)

	resp, err := httpClient.Do(req)
	if err != nil {
		return "", fmt.Errorf("failed to get client scopes: %w", err)
	}
	defer resp.Body.Close()

	var clientScopes []map[string]interface{}
	if err := json.NewDecoder(resp.Body).Decode(&clientScopes); err != nil {
		return "", fmt.Errorf("failed to decode client scopes: %w", err)
	}

	for _, scope := range clientScopes {
		if name, ok := scope["name"].(string); ok && name == scopeName {
			if id, ok := scope["id"].(string); ok {
				return id, nil
			}
		}
	}

	return "", nil // Not found
}

func (r *DisconnectedPlatformReconciler) updateKeycloakClientSecret(ctx context.Context, keycloakHost, clientID, realmName string) error {
	// Get admin credentials
	adminSecret := &corev1.Secret{}
	if err := r.Get(ctx, client.ObjectKey{Name: "mirror-operator-keycloak-initial-admin", Namespace: architectNamespace}, adminSecret); err != nil {
		return fmt.Errorf("failed to get admin secret: %w", err)
	}
	adminPassword := string(adminSecret.Data["password"])

	// Create HTTP client that skips TLS verification
	httpClient := &http.Client{
		Transport: &http.Transport{
			TLSClientConfig: &tls.Config{InsecureSkipVerify: true},
		},
		Timeout: 30 * time.Second,
	}

	// Get admin access token
	tokenURL := fmt.Sprintf("https://%s/realms/master/protocol/openid-connect/token", keycloakHost)
	tokenData := url.Values{}
	tokenData.Set("client_id", "admin-cli")
	tokenData.Set("username", "admin")
	tokenData.Set("password", adminPassword)
	tokenData.Set("grant_type", "password")

	tokenResp, err := httpClient.PostForm(tokenURL, tokenData)
	if err != nil {
		return fmt.Errorf("failed to get admin token: %w", err)
	}
	defer tokenResp.Body.Close()

	var tokenResult map[string]interface{}
	if err := json.NewDecoder(tokenResp.Body).Decode(&tokenResult); err != nil {
		return fmt.Errorf("failed to decode token response: %w", err)
	}

	accessToken, ok := tokenResult["access_token"].(string)
	if !ok {
		return fmt.Errorf("no access token in response: %v", tokenResult)
	}

	// Find client UUID by clientId
	clientsURL := fmt.Sprintf("https://%s/admin/realms/%s/clients?clientId=%s", keycloakHost, realmName, clientID)
	req, _ := http.NewRequestWithContext(ctx, "GET", clientsURL, nil)
	req.Header.Set("Authorization", "Bearer "+accessToken)

	clientsResp, err := httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("failed to list clients: %w", err)
	}
	defer clientsResp.Body.Close()

	var clients []map[string]interface{}
	if err := json.NewDecoder(clientsResp.Body).Decode(&clients); err != nil {
		return fmt.Errorf("failed to decode clients response: %w", err)
	}

	if len(clients) == 0 {
		return fmt.Errorf("client %s not found in realm %s", clientID, realmName)
	}

	clientUUID, ok := clients[0]["id"].(string)
	if !ok {
		return fmt.Errorf("client id not found in response")
	}

	// Get client secret
	secretURL := fmt.Sprintf("https://%s/admin/realms/%s/clients/%s/client-secret", keycloakHost, realmName, clientUUID)
	req, _ = http.NewRequestWithContext(ctx, "GET", secretURL, nil)
	req.Header.Set("Authorization", "Bearer "+accessToken)

	secretResp, err := httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("failed to get client secret: %w", err)
	}
	defer secretResp.Body.Close()

	var secretResult map[string]interface{}
	if err := json.NewDecoder(secretResp.Body).Decode(&secretResult); err != nil {
		return fmt.Errorf("failed to decode secret response: %w", err)
	}

	clientSecret, ok := secretResult["value"].(string)
	if !ok {
		return fmt.Errorf("no secret value in response: %v", secretResult)
	}

	// If the secret is a placeholder, regenerate it
	if clientSecret == "will-be-replaced-by-controller" {
		// Regenerate client secret
		regenerateURL := fmt.Sprintf("https://%s/admin/realms/%s/clients/%s/client-secret", keycloakHost, realmName, clientUUID)
		req, _ = http.NewRequestWithContext(ctx, "POST", regenerateURL, nil)
		req.Header.Set("Authorization", "Bearer "+accessToken)

		regenerateResp, err := httpClient.Do(req)
		if err != nil {
			return fmt.Errorf("failed to regenerate client secret: %w", err)
		}
		defer regenerateResp.Body.Close()

		var newSecretResult map[string]interface{}
		if err := json.NewDecoder(regenerateResp.Body).Decode(&newSecretResult); err != nil {
			return fmt.Errorf("failed to decode regenerate response: %w", err)
		}

		clientSecret, ok = newSecretResult["value"].(string)
		if !ok {
			return fmt.Errorf("no secret value in regenerate response: %v", newSecretResult)
		}
		log.FromContext(ctx).Info("Regenerated Keycloak client secret", "clientID", clientID)
	}

	// Update the OIDC secret with the retrieved client secret
	oidcSecret := &corev1.Secret{}
	if err := r.Get(ctx, client.ObjectKey{Name: "mirror-operator-keycloak-client-secret", Namespace: architectNamespace}, oidcSecret); err != nil {
		if !apierrors.IsNotFound(err) {
			return fmt.Errorf("failed to get OIDC secret: %w", err)
		}
		// Secret doesn't exist, create it
		oidcSecret = &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "mirror-operator-keycloak-client-secret",
				Namespace: architectNamespace,
			},
			StringData: map[string]string{
				"clientSecret": clientSecret,
			},
			Type: corev1.SecretTypeOpaque,
		}
		if err := r.Create(ctx, oidcSecret); err != nil {
			return fmt.Errorf("failed to create OIDC secret: %w", err)
		}
		log.FromContext(ctx).Info("Created OIDC secret with retrieved client secret", "clientID", clientID)
	} else {
		// Update existing secret - must use Data field, not StringData
		if oidcSecret.Data == nil {
			oidcSecret.Data = make(map[string][]byte)
		}
		oidcSecret.Data["clientSecret"] = []byte(clientSecret)
		if err := r.Update(ctx, oidcSecret); err != nil {
			return fmt.Errorf("failed to update OIDC secret: %w", err)
		}
		log.FromContext(ctx).Info("Updated OIDC secret with retrieved client secret", "clientID", clientID)
	}

	return nil
}

// resolveQuayS3Credentials returns S3 credentials from explicit CR spec values if provided,
// otherwise provisions an OBC and reads the auto-generated credentials.
func (r *DisconnectedPlatformReconciler) resolveQuayS3Credentials(ctx context.Context, platform *mirrorv1.DisconnectedPlatform, storage *mirrorv1.QuayStorageConfig) (*resolvedS3Credentials, error) {
	hasExplicit := storage.S3AccessKey != "" || storage.S3SecretKey != "" || storage.S3Bucket != "" || storage.S3Endpoint != ""
	if hasExplicit {
		endpoint := storage.S3Endpoint
		hostname := endpoint
		port := 443
		isSecure := true
		if strings.Contains(endpoint, ":") {
			parts := strings.Split(endpoint, ":")
			hostname = parts[0]
			if len(parts) == 2 {
				if p, err := strconv.Atoi(parts[1]); err == nil {
					port = p
					if port != 443 {
						isSecure = false
					}
				}
			}
		}
		return &resolvedS3Credentials{
			Hostname:  hostname,
			Port:      port,
			IsSecure:  isSecure,
			Bucket:    storage.S3Bucket,
			AccessKey: storage.S3AccessKey,
			SecretKey: storage.S3SecretKey,
		}, nil
	}

	return r.reconcileQuayOBC(ctx, platform)
}

// reconcileQuayConfig creates and manages a Quay registry for intermediate image storage
func (r *DisconnectedPlatformReconciler) reconcileQuayConfig(ctx context.Context, platform *mirrorv1.DisconnectedPlatform) error {
	logger := log.FromContext(ctx)

	if platform.Spec.Connected == nil || platform.Spec.Connected.Quay == nil {
		return nil
	}

	quayConfig := platform.Spec.Connected.Quay

	// If using external Quay, just update mirrorRegistry field
	if quayConfig.ExternalURL != "" {
		if platform.Spec.Connected.MirrorRegistry != quayConfig.ExternalURL {
			platform.Spec.Connected.MirrorRegistry = quayConfig.ExternalURL
			logger.Info("Using external Quay registry", "url", quayConfig.ExternalURL)
		}
		return nil
	}

	// Deploy managed Quay instance
	if quayConfig.Managed != nil && quayConfig.Managed.Enabled {
		quayRegistry := &unstructured.Unstructured{}
		quayRegistry.SetGroupVersionKind(schema.GroupVersionKind{
			Group:   "quay.redhat.com",
			Version: "v1",
			Kind:    "QuayRegistry",
		})
		quayRegistry.SetName("mirror-operator-quay")
		quayRegistry.SetNamespace(architectNamespace)

		useS3Storage := quayConfig.Managed.Storage != nil && quayConfig.Managed.Storage.Type == "s3"

		// Check if QuayRegistry already exists
		err := r.Get(ctx, client.ObjectKeyFromObject(quayRegistry), quayRegistry)
		if err == nil {
			// Get hostname first (needed for config bundle and mirrorRegistry)
			hostname, err := r.getQuayHostname(ctx, quayRegistry)
			if err != nil {
				logger.Error(err, "failed to get Quay hostname")
				return err
			}

			// QuayRegistry exists — ensure config bundle secret has valid S3 creds
			if useS3Storage {
				creds, err := r.resolveQuayS3Credentials(ctx, platform, quayConfig.Managed.Storage)
				if err != nil {
					return fmt.Errorf("failed to resolve Quay S3 credentials: %w", err)
				}
				if creds != nil {
					if err := r.createOrUpdateQuayS3ConfigSecret(ctx, quayRegistry, creds, hostname); err != nil {
						logger.Error(err, "failed to update Quay S3 config secret")
					}
				}
			} else {
				if err := r.ensureQuayCAInConfigBundle(ctx, quayRegistry); err != nil {
					logger.Error(err, "failed to inject CA into Quay config bundle, will retry on next reconciliation")
				}
			}

			if hostname != "" && platform.Spec.Connected.MirrorRegistry != hostname+"/mirror" {
				newRegistry := hostname + "/mirror"
				logger.Info("Updated mirrorRegistry from managed Quay", "registry", newRegistry)

				latest := &mirrorv1.DisconnectedPlatform{}
				if err := r.Get(ctx, client.ObjectKeyFromObject(platform), latest); err != nil {
					return fmt.Errorf("failed to refetch platform for mirrorRegistry update: %w", err)
				}

				latest.Spec.Connected.MirrorRegistry = newRegistry
				if err := r.Update(ctx, latest); err != nil {
					return fmt.Errorf("failed to update mirrorRegistry: %w", err)
				}

				platform.Spec.Connected.MirrorRegistry = newRegistry
			}

			// Ensure TLS passthrough: cert-manager Certificate, passthrough Route, and unmanaged components
			passthroughHostname := hostname
			if passthroughHostname == "" {
				if domain, err := r.getClusterIngressDomain(ctx); err == nil {
					passthroughHostname = quayRegistry.GetName() + "-quay-" + quayRegistry.GetNamespace() + "." + domain
				}
			}
			if passthroughHostname != "" {
				if err := r.ensureQuayTLSCertificate(ctx, platform, passthroughHostname); err != nil {
					logger.Error(err, "failed to ensure Quay TLS certificate")
				}
			}
			if err := r.ensureQuayPassthroughRoute(ctx, platform, quayRegistry); err != nil {
				logger.Error(err, "failed to ensure Quay passthrough route")
			}
			if err := r.ensureQuayComponentsUnmanaged(ctx, quayRegistry); err != nil {
				logger.Error(err, "failed to update QuayRegistry components to unmanaged route/tls")
			}

			if err := r.ensureQuayGunicornTimeout(ctx, quayRegistry); err != nil {
				logger.Error(err, "failed to ensure Quay gunicorn timeout")
			}

			// Configure Clair VEX if needed for existing QuayRegistry
			if quayConfig.Managed.Clair != nil && quayConfig.Managed.Clair.UseRedHatVEXOnly {
				if err := r.configureClairVEX(ctx, quayRegistry); err != nil {
					logger.Error(err, "failed to configure Clair VEX")
					return err
				}
			}

			return nil
		} else if !apierrors.IsNotFound(err) {
			return err
		}

		// Create new QuayRegistry
		logger.Info("Creating managed Quay registry")

		// If S3 storage, resolve credentials before creating QuayRegistry
		var creds *resolvedS3Credentials
		if useS3Storage {
			creds, err = r.resolveQuayS3Credentials(ctx, platform, quayConfig.Managed.Storage)
			if err != nil {
				return fmt.Errorf("failed to resolve Quay S3 credentials: %w", err)
			}
			if creds == nil {
				logger.Info("Waiting for Quay S3 OBC credentials to become ready")
				return nil
			}
		}

		objectStorageManaged := !useS3Storage
		replicaOverride := r.resolveQuayReplicaOverride(ctx, quayConfig.Managed.Replicas)
		components := buildQuayComponents(replicaOverride, objectStorageManaged, false, false)

		if err := unstructured.SetNestedSlice(quayRegistry.Object, components, "spec", "components"); err != nil {
			return fmt.Errorf("failed to set QuayRegistry components: %w", err)
		}

		// Always set config bundle (needed for TLS cert/key even without S3)
		if err := unstructured.SetNestedField(quayRegistry.Object, quayRegistry.GetName()+"-config-bundle", "spec", "configBundleSecret"); err != nil {
			return fmt.Errorf("failed to set configBundleSecret: %w", err)
		}

		// Derive hostname for config bundle and TLS certificate
		var newQuayHostname string
		if domain, err := r.getClusterIngressDomain(ctx); err == nil {
			newQuayHostname = quayRegistry.GetName() + "-quay-" + quayRegistry.GetNamespace() + "." + domain
			if err := r.ensureQuayTLSCertificate(ctx, platform, newQuayHostname); err != nil {
				logger.Error(err, "failed to ensure Quay TLS certificate, will retry")
			}
		}

		if err := r.Create(ctx, quayRegistry); err != nil {
			return fmt.Errorf("failed to create QuayRegistry: %w", err)
		}

		logger.Info("Created managed Quay registry", "name", quayRegistry.GetName(), "s3Storage", useS3Storage)

		if useS3Storage {
			if err := r.createOrUpdateQuayS3ConfigSecret(ctx, quayRegistry, creds, newQuayHostname); err != nil {
				logger.Error(err, "failed to create Quay S3 config secret, will retry on next reconciliation")
			}
		} else {
			if err := r.ensureQuayCAInConfigBundle(ctx, quayRegistry); err != nil {
				logger.Error(err, "failed to inject CA into Quay config bundle, will retry on next reconciliation")
			}
		}

		// Create passthrough route
		if err := r.ensureQuayPassthroughRoute(ctx, platform, quayRegistry); err != nil {
			logger.Error(err, "failed to create Quay passthrough route, will retry on next reconciliation")
		}

		if quayConfig.Managed.Clair != nil && quayConfig.Managed.Clair.UseRedHatVEXOnly {
			if err := r.configureClairVEX(ctx, quayRegistry); err != nil {
				logger.Error(err, "failed to configure Clair VEX, will retry on next reconciliation")
			}
		}

		return nil
	}

	return nil
}

// getQuayTLSCertData reads the cert-manager-issued TLS secret and returns the cert and key PEM bytes.
func (r *DisconnectedPlatformReconciler) getQuayTLSCertData(ctx context.Context) (certPEM, keyPEM []byte, err error) {
	tlsSecret := &corev1.Secret{}
	if err := r.Get(ctx, client.ObjectKey{Name: "mirror-operator-quay-tls", Namespace: architectNamespace}, tlsSecret); err != nil {
		return nil, nil, err
	}
	certPEM, hasCert := tlsSecret.Data["tls.crt"]
	keyPEM, hasKey := tlsSecret.Data["tls.key"]
	if !hasCert || !hasKey || len(certPEM) == 0 || len(keyPEM) == 0 {
		return nil, nil, fmt.Errorf("TLS secret mirror-operator-quay-tls missing tls.crt or tls.key")
	}
	return certPEM, keyPEM, nil
}

// createOrUpdateQuayS3ConfigSecret creates or updates the config bundle secret for Quay with resolved S3 credentials.
func (r *DisconnectedPlatformReconciler) createOrUpdateQuayS3ConfigSecret(ctx context.Context, quayRegistry *unstructured.Unstructured, creds *resolvedS3Credentials, serverHostname string) error {
	logger := log.FromContext(ctx)

	quayConfig := map[string]interface{}{
		"DISTRIBUTED_STORAGE_CONFIG": map[string]interface{}{
			"default": []interface{}{
				"RadosGWStorage",
				map[string]interface{}{
					"hostname":              creds.Hostname,
					"is_secure":             creds.IsSecure,
					"port":                  creds.Port,
					"bucket_name":           creds.Bucket,
					"access_key":            creds.AccessKey,
					"secret_key":            creds.SecretKey,
					"storage_path":          "/datastorage/registry",
					"server_side_assembly":  false,
					"maximum_chunk_size_mb": 100,
				},
			},
		},
		"DISTRIBUTED_STORAGE_DEFAULT_LOCATIONS": []interface{}{},
		"DISTRIBUTED_STORAGE_PREFERENCE": []interface{}{
			"default",
		},
	}

	if serverHostname != "" {
		quayConfig["SERVER_HOSTNAME"] = serverHostname
		quayConfig["PREFERRED_URL_SCHEME"] = "https"
	}
	quayConfig["FEATURE_PROXY_STORAGE"] = true
	quayConfig["MAXIMUM_LAYER_SIZE"] = "20G"
	// Set Nginx timeouts to match the Gunicorn worker timeout (300s) so the
	// blob-upload location's client_body_timeout doesn't default to 60s and
	// cause upload failures on slow networks.
	quayConfig["NGINX_TIMEOUT_S"] = 300

	configYAML, err := yaml.Marshal(quayConfig)
	if err != nil {
		return fmt.Errorf("failed to marshal Quay config: %w", err)
	}

	data := map[string][]byte{"config.yaml": configYAML}

	certPEM, keyPEM, err := r.getQuayTLSCertData(ctx)
	if err == nil {
		data["ssl.cert"] = certPEM
		data["ssl.key"] = keyPEM
	} else {
		logger.V(1).Info("Quay TLS cert not yet available, config bundle will not include TLS keys", "error", err)
	}

	if caData, err := r.getClusterCABundleData(ctx); err == nil && len(caData) > 0 {
		data["extra_ca_cert_cluster-ca.crt"] = caData
	}

	secretName := quayRegistry.GetName() + "-config-bundle"
	existing := &corev1.Secret{}
	if err := r.Get(ctx, client.ObjectKey{Name: secretName, Namespace: quayRegistry.GetNamespace()}, existing); err == nil {
		existing.Data = data
		if err := r.Update(ctx, existing); err != nil {
			return fmt.Errorf("failed to update Quay config bundle secret: %w", err)
		}
		logger.Info("Updated Quay S3 config bundle secret", "secret", secretName)
		return nil
	} else if !apierrors.IsNotFound(err) {
		return err
	}

	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      secretName,
			Namespace: quayRegistry.GetNamespace(),
		},
		Data: data,
		Type: corev1.SecretTypeOpaque,
	}

	if quayRegistry.GetUID() != "" {
		secret.SetOwnerReferences([]metav1.OwnerReference{
			{
				APIVersion: quayRegistry.GetAPIVersion(),
				Kind:       quayRegistry.GetKind(),
				Name:       quayRegistry.GetName(),
				UID:        quayRegistry.GetUID(),
				Controller: func() *bool { b := true; return &b }(),
			},
		})
	}

	if err := r.Create(ctx, secret); err != nil {
		return err
	}
	logger.Info("Created Quay S3 config bundle secret", "secret", secretName)
	return nil
}

// resolvedS3Credentials holds S3 storage credentials resolved from either the CR spec or an OBC.
type resolvedS3Credentials struct {
	Hostname  string
	Port      int
	IsSecure  bool
	Bucket    string
	AccessKey string
	SecretKey string
}

// reconcileQuayOBC ensures an ObjectBucketClaim exists for Quay S3 storage and returns
// the resolved credentials. Returns nil credentials if the OBC is not yet ready.
func (r *DisconnectedPlatformReconciler) reconcileQuayOBC(ctx context.Context, platform *mirrorv1.DisconnectedPlatform) (*resolvedS3Credentials, error) {
	logger := log.FromContext(ctx)

	obcName := "quay-storage"
	obc := &unstructured.Unstructured{}
	obc.SetGroupVersionKind(schema.GroupVersionKind{
		Group:   "objectbucket.io",
		Version: "v1alpha1",
		Kind:    "ObjectBucketClaim",
	})
	obc.SetName(obcName)
	obc.SetNamespace(architectNamespace)

	existing := &unstructured.Unstructured{}
	existing.SetGroupVersionKind(obc.GroupVersionKind())
	if err := r.Get(ctx, client.ObjectKeyFromObject(obc), existing); apierrors.IsNotFound(err) {
		obc.Object["spec"] = map[string]interface{}{
			"generateBucketName": obcName,
			"storageClassName":   "openshift-storage.noobaa.io",
		}
		if err := ctrl.SetControllerReference(platform, obc, r.Scheme); err != nil {
			return nil, fmt.Errorf("failed to set owner reference on Quay OBC: %w", err)
		}
		if err := r.Create(ctx, obc); err != nil {
			return nil, fmt.Errorf("failed to create Quay storage OBC: %w", err)
		}
		logger.Info("Created Quay storage ObjectBucketClaim")
		return nil, nil
	} else if err != nil {
		return nil, fmt.Errorf("failed to get Quay storage OBC: %w", err)
	}

	obcConfigMap := &corev1.ConfigMap{}
	if err := r.Get(ctx, client.ObjectKey{Name: obcName, Namespace: architectNamespace}, obcConfigMap); err != nil {
		logger.Info("Quay storage OBC ConfigMap not ready yet")
		return nil, nil
	}

	obcSecret := &corev1.Secret{}
	if err := r.Get(ctx, client.ObjectKey{Name: obcName, Namespace: architectNamespace}, obcSecret); err != nil {
		logger.Info("Quay storage OBC Secret not ready yet")
		return nil, nil
	}

	hostname := obcConfigMap.Data["BUCKET_HOST"]
	portStr := obcConfigMap.Data["BUCKET_PORT"]
	port := 443
	isSecure := true
	if portStr != "" {
		if p, err := strconv.Atoi(portStr); err == nil {
			port = p
			if port != 443 {
				isSecure = false
			}
		}
	}

	// Keep internal S3 service hostname for Quay storage access to avoid
	// route timeouts on large blob uploads. Append .cluster.local if needed
	// so the FQDN resolves inside the Quay pod.
	if hostname == "s3.openshift-storage.svc" {
		hostname = "s3.openshift-storage.svc.cluster.local"
		logger.Info("Using internal S3 service for Quay storage", "hostname", hostname)
	}

	return &resolvedS3Credentials{
		Hostname:  hostname,
		Port:      port,
		IsSecure:  isSecure,
		Bucket:    obcConfigMap.Data["BUCKET_NAME"],
		AccessKey: string(obcSecret.Data["AWS_ACCESS_KEY_ID"]),
		SecretKey: string(obcSecret.Data["AWS_SECRET_ACCESS_KEY"]),
	}, nil
}

// configureClairVEX configures Clair to use only Red Hat VEX data for vulnerability scanning
func (r *DisconnectedPlatformReconciler) configureClairVEX(ctx context.Context, quayRegistry *unstructured.Unstructured) error {
	logger := log.FromContext(ctx)

	// Find the Clair deployment
	deployment := &appsv1.Deployment{}
	deploymentName := quayRegistry.GetName() + "-clair-app"
	if err := r.Get(ctx, client.ObjectKey{Name: deploymentName, Namespace: quayRegistry.GetNamespace()}, deployment); err != nil {
		if apierrors.IsNotFound(err) {
			logger.Info("Clair deployment not found yet, will configure on next reconciliation", "deployment", deploymentName)
			return nil
		}
		return fmt.Errorf("failed to get Clair deployment: %w", err)
	}

	// Get the current Clair config secret name from the deployment
	var currentConfigSecret string
	for _, vol := range deployment.Spec.Template.Spec.Volumes {
		if vol.Name == "config" && vol.Secret != nil {
			currentConfigSecret = vol.Secret.SecretName
			break
		}
	}

	if currentConfigSecret == "" {
		return fmt.Errorf("could not find config volume in Clair deployment")
	}

	// Read the current config
	currentSecret := &corev1.Secret{}
	if err := r.Get(ctx, client.ObjectKey{Name: currentConfigSecret, Namespace: quayRegistry.GetNamespace()}, currentSecret); err != nil {
		return fmt.Errorf("failed to get current Clair config secret: %w", err)
	}

	// Parse the current config to extract key values
	clairConfig := string(currentSecret.Data["config.yaml"])

	// Extract PSK key and connection strings
	pskKey := extractPSKKey(clairConfig)
	connString := extractValue(clairConfig, "connstring")
	webhookTarget := extractValue(clairConfig, "target")

	// Create VEX-only configuration
	vexConfig := fmt.Sprintf(`auth:
    psk:
        iss:
            - quay
            - clairctl
        key: %s
http_listen_addr: :8080
indexer:
    connstring: %s
    layer_scan_concurrency: 5
    migrations: true
    scanlock_retry: 10
log_level: info
matcher:
    connstring: %s
    migrations: true
metrics:
    name: prometheus
notifier:
    connstring: %s
    delivery_interval: 1m0s
    migrations: true
    poll_interval: 5m0s
    webhook:
        callback: http://mirror-operator-quay-clair-app/notifier/api/v1/notifications
        target: %s
updaters:
    sets:
        - rhcc
    config:
        rhcc:
            url: https://access.redhat.com/security/data/csaf/v2/vex/
            vex: true
`, pskKey, connString, connString, connString, webhookTarget)

	// Create or update the custom config secret
	customSecretName := quayRegistry.GetName() + "-clair-vex-config"
	customSecret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      customSecretName,
			Namespace: quayRegistry.GetNamespace(),
		},
		StringData: map[string]string{
			"config.yaml": vexConfig,
		},
	}

	// Set owner reference if QuayRegistry has UID
	if quayRegistry.GetUID() != "" {
		customSecret.SetOwnerReferences([]metav1.OwnerReference{
			{
				APIVersion: quayRegistry.GetAPIVersion(),
				Kind:       quayRegistry.GetKind(),
				Name:       quayRegistry.GetName(),
				UID:        quayRegistry.GetUID(),
				Controller: func() *bool { b := true; return &b }(),
			},
		})
	}

	if err := r.Create(ctx, customSecret); err != nil {
		if apierrors.IsAlreadyExists(err) {
			// Update existing secret
			existing := &corev1.Secret{}
			if err := r.Get(ctx, client.ObjectKey{Name: customSecretName, Namespace: quayRegistry.GetNamespace()}, existing); err != nil {
				return err
			}
			existing.StringData = customSecret.StringData
			if err := r.Update(ctx, existing); err != nil {
				return err
			}
			logger.Info("Updated Clair VEX config secret", "secret", customSecretName)
		} else {
			return err
		}
	} else {
		logger.Info("Created Clair VEX config secret", "secret", customSecretName)
	}

	// Update the deployment to use the custom config secret (if not already using it)
	if currentConfigSecret != customSecretName {
		for i, vol := range deployment.Spec.Template.Spec.Volumes {
			if vol.Name == "config" {
				deployment.Spec.Template.Spec.Volumes[i].Secret.SecretName = customSecretName
				break
			}
		}

		if err := r.Update(ctx, deployment); err != nil {
			return fmt.Errorf("failed to update Clair deployment with VEX config: %w", err)
		}
		logger.Info("Updated Clair deployment to use VEX-only configuration", "deployment", deploymentName)
	}

	return nil
}

// Helper functions to extract values from existing Clair config
func extractPSKKey(config string) string {
	lines := strings.Split(config, "\n")
	for _, line := range lines {
		if strings.Contains(line, "key:") {
			return strings.TrimSpace(strings.Split(line, "key:")[1])
		}
	}
	return ""
}

func extractValue(config, key string) string {
	lines := strings.Split(config, "\n")
	for _, line := range lines {
		if strings.Contains(line, key+":") {
			parts := strings.Split(line, key+":")
			if len(parts) >= 2 {
				return strings.TrimSpace(parts[1])
			}
		}
	}
	return ""
}

// getQuayHostname extracts the hostname from a QuayRegistry resource
func (r *DisconnectedPlatformReconciler) getQuayHostname(ctx context.Context, quayRegistry *unstructured.Unstructured) (string, error) {
	// Get hostname from QuayRegistry status
	hostname, found, err := unstructured.NestedString(quayRegistry.Object, "status", "registryEndpoint")
	if err != nil {
		return "", err
	}
	if !found || hostname == "" {
		// Try getting from route
		route := &unstructured.Unstructured{}
		route.SetGroupVersionKind(schema.GroupVersionKind{
			Group:   "route.openshift.io",
			Version: "v1",
			Kind:    "Route",
		})
		route.SetName(quayRegistry.GetName() + "-quay")
		route.SetNamespace(quayRegistry.GetNamespace())

		if err := r.Get(ctx, client.ObjectKeyFromObject(route), route); err != nil {
			if apierrors.IsNotFound(err) {
				return "", nil
			}
			return "", err
		}

		hostname, _, _ = unstructured.NestedString(route.Object, "spec", "host")
	}

	// Remove protocol if present
	hostname = strings.TrimPrefix(hostname, "https://")
	hostname = strings.TrimPrefix(hostname, "http://")

	return hostname, nil
}

func (r *DisconnectedPlatformReconciler) ensureQuayGunicornTimeout(ctx context.Context, quayRegistry *unstructured.Unstructured) error {
	logger := log.FromContext(ctx)

	components, found, err := unstructured.NestedSlice(quayRegistry.Object, "spec", "components")
	if err != nil || !found {
		return err
	}

	desiredEnvVars := []map[string]interface{}{
		{"name": "GUNICORN_CMD_ARGS", "value": "--timeout 300"},
		{"name": "WORKER_COUNT_REGISTRY", "value": "2"},
	}

	needsUpdate := false
	for i, comp := range components {
		c, ok := comp.(map[string]interface{})
		if !ok {
			continue
		}
		kind, _, _ := unstructured.NestedString(c, "kind")
		if kind != "quay" {
			continue
		}

		envList, _, _ := unstructured.NestedSlice(c, "overrides", "env")
		existingNames := map[string]bool{}
		for _, e := range envList {
			entry, ok := e.(map[string]interface{})
			if !ok {
				continue
			}
			if name, ok := entry["name"].(string); ok {
				existingNames[name] = true
			}
		}

		for _, desired := range desiredEnvVars {
			if !existingNames[desired["name"].(string)] {
				envList = append(envList, desired)
				needsUpdate = true
			}
		}

		if !needsUpdate {
			return nil
		}

		if c["overrides"] == nil {
			c["overrides"] = map[string]interface{}{}
		}
		overrides := c["overrides"].(map[string]interface{})
		overrides["env"] = envList
		components[i] = c
		break
	}

	if !needsUpdate {
		return nil
	}

	logger.Info("Setting GUNICORN_CMD_ARGS on QuayRegistry for large blob upload support")
	if err := unstructured.SetNestedSlice(quayRegistry.Object, components, "spec", "components"); err != nil {
		return err
	}
	return r.Update(ctx, quayRegistry)
}

func (r *DisconnectedPlatformReconciler) ensureQuayComponentsUnmanaged(ctx context.Context, quayRegistry *unstructured.Unstructured) error {
	logger := log.FromContext(ctx)

	components, found, err := unstructured.NestedSlice(quayRegistry.Object, "spec", "components")
	if err != nil || !found {
		return err
	}

	needsUpdate := false
	for i, comp := range components {
		c, ok := comp.(map[string]interface{})
		if !ok {
			continue
		}
		kind, _, _ := unstructured.NestedString(c, "kind")
		if kind == "route" || kind == "tls" {
			managed, _, _ := unstructured.NestedBool(c, "managed")
			if managed {
				c["managed"] = false
				components[i] = c
				needsUpdate = true
			}
		}
	}

	if !needsUpdate {
		return nil
	}

	logger.Info("Updating QuayRegistry to set route and tls components to unmanaged")
	if err := unstructured.SetNestedSlice(quayRegistry.Object, components, "spec", "components"); err != nil {
		return err
	}
	return r.Update(ctx, quayRegistry)
}

// ensureAWSLoadBalancerTimeout detects AWS platform and increases the CLB idle
// timeout on the default IngressController to prevent connection resets during
// large blob uploads through the route.
func (r *DisconnectedPlatformReconciler) ensureAWSLoadBalancerTimeout(ctx context.Context) error {
	logger := log.FromContext(ctx)

	infra := &unstructured.Unstructured{}
	infra.SetGroupVersionKind(schema.GroupVersionKind{
		Group:   "config.openshift.io",
		Version: "v1",
		Kind:    "Infrastructure",
	})
	infra.SetName("cluster")

	if err := r.Get(ctx, client.ObjectKeyFromObject(infra), infra); err != nil {
		return fmt.Errorf("failed to get Infrastructure: %w", err)
	}

	platformType, _, _ := unstructured.NestedString(infra.Object, "status", "platformStatus", "type")
	if platformType != "AWS" {
		return nil
	}

	ic := &unstructured.Unstructured{}
	ic.SetGroupVersionKind(schema.GroupVersionKind{
		Group:   "operator.openshift.io",
		Version: "v1",
		Kind:    "IngressController",
	})
	ic.SetName("default")
	ic.SetNamespace("openshift-ingress-operator")

	if err := r.Get(ctx, client.ObjectKeyFromObject(ic), ic); err != nil {
		return fmt.Errorf("failed to get IngressController: %w", err)
	}

	currentTimeout, _, _ := unstructured.NestedString(ic.Object,
		"spec", "endpointPublishingStrategy", "loadBalancer", "providerParameters", "aws", "classicLoadBalancer", "connectionIdleTimeout")
	if currentTimeout == "5m0s" {
		return nil
	}

	// Read existing values for required fields so validation passes
	scope, _, _ := unstructured.NestedString(ic.Object, "spec", "endpointPublishingStrategy", "loadBalancer", "scope")
	if scope == "" {
		scope = "External"
	}
	awsType, _, _ := unstructured.NestedString(ic.Object, "spec", "endpointPublishingStrategy", "loadBalancer", "providerParameters", "aws", "type")
	if awsType == "" {
		awsType = "Classic"
	}

	// Preserve the required endpointPublishingStrategy.type field
	epsType, _, _ := unstructured.NestedString(ic.Object, "spec", "endpointPublishingStrategy", "type")
	if epsType == "" {
		epsType = "LoadBalancerService"
	}

	logger.Info("Setting AWS CLB idle timeout to 5m for large blob uploads", "current", currentTimeout)
	unstructured.SetNestedField(ic.Object, epsType, "spec", "endpointPublishingStrategy", "type")
	unstructured.SetNestedField(ic.Object, scope, "spec", "endpointPublishingStrategy", "loadBalancer", "scope")
	unstructured.SetNestedField(ic.Object, "AWS", "spec", "endpointPublishingStrategy", "loadBalancer", "providerParameters", "type")
	unstructured.SetNestedField(ic.Object, awsType, "spec", "endpointPublishingStrategy", "loadBalancer", "providerParameters", "aws", "type")
	unstructured.SetNestedField(ic.Object, "5m0s",
		"spec", "endpointPublishingStrategy", "loadBalancer", "providerParameters", "aws", "classicLoadBalancer", "connectionIdleTimeout")
	return r.Update(ctx, ic)
}

func (r *DisconnectedPlatformReconciler) reconcileRHTASConfig(ctx context.Context, platform *mirrorv1.DisconnectedPlatform) error {
	cfg := platform.Spec.Connected.RHTAS
	if cfg == nil || cfg.OIDC == nil {
		return nil
	}

	securesign := &unstructured.Unstructured{}
	securesign.SetGroupVersionKind(securesignGVK)
	securesign.SetName("mirror-operator-securesign")
	securesign.SetNamespace(architectNamespace)

	if err := r.Get(ctx, client.ObjectKeyFromObject(securesign), securesign); err == nil {
		annotations := securesign.GetAnnotations()
		if annotations == nil || annotations["rhtas.redhat.com/trusted-ca"] != combinedCABundleName {
			if annotations == nil {
				annotations = make(map[string]string)
			}
			annotations["rhtas.redhat.com/trusted-ca"] = combinedCABundleName
			securesign.SetAnnotations(annotations)
			if err := r.Update(ctx, securesign); err != nil {
				log.FromContext(ctx).Error(err, "failed to update Securesign trusted-ca annotation")
			}
		}
		return nil
	} else if !apierrors.IsNotFound(err) {
		return err
	}

	issuerURL := cfg.OIDC.Issuer
	clientID := cfg.OIDC.ClientID
	oidcType := cfg.OIDC.Type

	if cfg.OIDC.Managed != nil && cfg.OIDC.Managed.Enabled {
		ingress := &unstructured.Unstructured{}
		ingress.SetGroupVersionKind(schema.GroupVersionKind{
			Group:   "config.openshift.io",
			Version: "v1",
			Kind:    "Ingress",
		})
		ingress.SetName("cluster")
		if err := r.Get(ctx, client.ObjectKeyFromObject(ingress), ingress); err != nil {
			return fmt.Errorf("failed to get cluster ingress: %w", err)
		}
		domain, _, _ := unstructured.NestedString(ingress.Object, "spec", "domain")

		realmName := cfg.OIDC.Managed.Realm
		if realmName == "" {
			realmName = "trusted-artifact-signer"
		}

		issuerURL = fmt.Sprintf("https://keycloak.%s/realms/%s", domain, realmName)
		clientID = "trusted-artifact-signer"
		if oidcType == "" {
			oidcType = "email"
		}
	}

	if issuerURL == "" || clientID == "" {
		return fmt.Errorf("OIDC issuer and clientID are required")
	}

	spec := map[string]interface{}{
		"fulcio": map[string]interface{}{
			"enabled": true,
			"certificate": map[string]interface{}{
				"organizationName":  "Red Hat",
				"organizationEmail": "rhtas@redhat.com",
			},
			"config": map[string]interface{}{
				"OIDCIssuers": []interface{}{
					map[string]interface{}{
						"ClientID":  clientID,
						"Issuer":    issuerURL,
						"IssuerURL": issuerURL,
						"Type":      oidcType,
					},
				},
			},
		},
		"rekor": map[string]interface{}{
			"enabled": true,
		},
		"ctlog": map[string]interface{}{
			"enabled": true,
		},
		"trillian": map[string]interface{}{
			"enabled": true,
		},
		"tuf": map[string]interface{}{
			"enabled": true,
		},
	}

	if cfg.Database != nil {
		dbConfig := map[string]interface{}{
			"host": cfg.Database.Host,
			"name": cfg.Database.Name,
		}
		if cfg.Database.Port > 0 {
			dbConfig["port"] = int64(cfg.Database.Port)
		}
		if cfg.Database.Username != "" {
			dbConfig["username"] = cfg.Database.Username
		}
		if cfg.Database.Password != "" {
			dbConfig["password"] = cfg.Database.Password
		}

		spec["trillian"].(map[string]interface{})["database"] = dbConfig
		spec["rekor"].(map[string]interface{})["database"] = dbConfig
	}

	securesign.Object["spec"] = spec
	securesign.SetAnnotations(map[string]string{
		"rhtas.redhat.com/trusted-ca": combinedCABundleName,
	})

	return r.Create(ctx, securesign)
}

func (r *DisconnectedPlatformReconciler) deleteRHTASConfig(ctx context.Context) {
	securesign := &unstructured.Unstructured{}
	securesign.SetGroupVersionKind(securesignGVK)
	securesign.SetName("mirror-operator-securesign")
	securesign.SetNamespace(architectNamespace)
	if err := r.Delete(ctx, securesign); err != nil && !apierrors.IsNotFound(err) {
		log.FromContext(ctx).Error(err, "failed to delete RHTAS config")
	}

	cm := &corev1.ConfigMap{}
	cm.Name = "rhtas-trusted-root"
	cm.Namespace = architectNamespace
	if err := r.Delete(ctx, cm); err != nil && !apierrors.IsNotFound(err) {
		log.FromContext(ctx).Error(err, "failed to delete RHTAS trusted root ConfigMap")
	}
}

func (r *DisconnectedPlatformReconciler) ensureKeycloakTLS(ctx context.Context, platform *mirrorv1.DisconnectedPlatform, hostname, secretName string) error {
	// Require certIssuer to be explicitly specified at the connected level
	if platform.Spec.Connected.CertIssuer == nil {
		return fmt.Errorf("spec.connected.certIssuer must be specified when not using custom tlsSecret")
	}

	issuerName := platform.Spec.Connected.CertIssuer.Name
	issuerKind := "ClusterIssuer" // Default to ClusterIssuer
	if platform.Spec.Connected.CertIssuer.Kind != "" {
		issuerKind = platform.Spec.Connected.CertIssuer.Kind
	}

	cert := &unstructured.Unstructured{}
	cert.SetGroupVersionKind(certificateGVK)
	cert.SetName("keycloak-certificate")
	cert.SetNamespace(architectNamespace)

	if err := r.Get(ctx, client.ObjectKeyFromObject(cert), cert); apierrors.IsNotFound(err) {
		cert.Object["spec"] = map[string]interface{}{
			"secretName": secretName,
			"issuerRef": map[string]interface{}{
				"name": issuerName,
				"kind": issuerKind,
			},
			"commonName": hostname,
			"dnsNames": []interface{}{
				hostname,
			},
			"duration":    "8760h",
			"renewBefore": "720h",
		}
		if err := r.Create(ctx, cert); err != nil {
			return fmt.Errorf("failed to create certificate: %w", err)
		}
		log.FromContext(ctx).Info("Created certificate for Keycloak", "issuer", issuerName, "kind", issuerKind)
	}

	return nil
}

func (r *DisconnectedPlatformReconciler) ensureQuayTLSCertificate(ctx context.Context, platform *mirrorv1.DisconnectedPlatform, hostname string) error {
	if platform.Spec.Connected == nil || platform.Spec.Connected.CertIssuer == nil {
		return fmt.Errorf("spec.connected.certIssuer must be specified for Quay TLS passthrough")
	}

	issuerName := platform.Spec.Connected.CertIssuer.Name
	issuerKind := "ClusterIssuer"
	if platform.Spec.Connected.CertIssuer.Kind != "" {
		issuerKind = platform.Spec.Connected.CertIssuer.Kind
	}

	cert := &unstructured.Unstructured{}
	cert.SetGroupVersionKind(certificateGVK)
	cert.SetName("quay-certificate")
	cert.SetNamespace(architectNamespace)

	if err := r.Get(ctx, client.ObjectKeyFromObject(cert), cert); apierrors.IsNotFound(err) {
		cert.Object["spec"] = map[string]interface{}{
			"secretName": "mirror-operator-quay-tls",
			"issuerRef": map[string]interface{}{
				"name": issuerName,
				"kind": issuerKind,
			},
			"dnsNames": []interface{}{
				hostname,
			},
			"duration":    "8760h",
			"renewBefore": "720h",
		}
		if err := r.Create(ctx, cert); err != nil {
			return fmt.Errorf("failed to create Quay TLS certificate: %w", err)
		}
		log.FromContext(ctx).Info("Created cert-manager Certificate for Quay TLS passthrough", "issuer", issuerName, "kind", issuerKind, "hostname", hostname)
	}

	return nil
}

func (r *DisconnectedPlatformReconciler) getClusterIngressDomain(ctx context.Context) (string, error) {
	ingress := &unstructured.Unstructured{}
	ingress.SetGroupVersionKind(schema.GroupVersionKind{
		Group:   "config.openshift.io",
		Version: "v1",
		Kind:    "Ingress",
	})
	ingress.SetName("cluster")

	if err := r.Get(ctx, client.ObjectKeyFromObject(ingress), ingress); err != nil {
		return "", fmt.Errorf("failed to get cluster ingress config: %w", err)
	}

	domain, found, err := unstructured.NestedString(ingress.Object, "spec", "domain")
	if err != nil || !found || domain == "" {
		return "", fmt.Errorf("cluster ingress domain not found")
	}

	return domain, nil
}

func (r *DisconnectedPlatformReconciler) ensureQuayPassthroughRoute(ctx context.Context, platform *mirrorv1.DisconnectedPlatform, quayRegistry *unstructured.Unstructured) error {
	logger := log.FromContext(ctx)

	routeName := quayRegistry.GetName() + "-quay"
	serviceName := quayRegistry.GetName() + "-quay-app"

	route := &unstructured.Unstructured{}
	route.SetGroupVersionKind(routeGVK)
	route.SetName(routeName)
	route.SetNamespace(quayRegistry.GetNamespace())

	if err := r.Get(ctx, client.ObjectKeyFromObject(route), route); err == nil {
		termination, _, _ := unstructured.NestedString(route.Object, "spec", "tls", "termination")
		if termination == "passthrough" {
			return nil
		}
		// Existing route is not passthrough (e.g. edge from Quay Operator) — replace it
		logger.Info("Deleting existing non-passthrough Quay route for replacement", "route", routeName, "currentTermination", termination)
		if err := r.Delete(ctx, route); err != nil {
			return fmt.Errorf("failed to delete existing Quay route: %w", err)
		}
	} else if !apierrors.IsNotFound(err) {
		return err
	}

	domain, err := r.getClusterIngressDomain(ctx)
	if err != nil {
		return err
	}
	hostname := routeName + "-" + quayRegistry.GetNamespace() + "." + domain

	newRoute := &unstructured.Unstructured{}
	newRoute.SetGroupVersionKind(routeGVK)
	newRoute.SetName(routeName)
	newRoute.SetNamespace(quayRegistry.GetNamespace())
	newRoute.SetLabels(map[string]string{
		"app.kubernetes.io/name":       "quay-registry",
		"app.kubernetes.io/part-of":    "mirror-operator",
		"app.kubernetes.io/managed-by": "mirror-operator",
	})

	unstructured.SetNestedField(newRoute.Object, hostname, "spec", "host")
	unstructured.SetNestedField(newRoute.Object, "Service", "spec", "to", "kind")
	unstructured.SetNestedField(newRoute.Object, serviceName, "spec", "to", "name")
	unstructured.SetNestedField(newRoute.Object, int64(100), "spec", "to", "weight")
	unstructured.SetNestedField(newRoute.Object, "https", "spec", "port", "targetPort")
	unstructured.SetNestedField(newRoute.Object, "passthrough", "spec", "tls", "termination")

	setOwnerReference(newRoute, platform)

	if err := r.Create(ctx, newRoute); err != nil {
		return fmt.Errorf("failed to create Quay passthrough route: %w", err)
	}

	logger.Info("Created Quay passthrough route", "route", routeName, "hostname", hostname)
	return nil
}

func (r *DisconnectedPlatformReconciler) deleteManagedKeycloak(ctx context.Context) {
	realm := &unstructured.Unstructured{}
	realm.SetGroupVersionKind(keycloakRealmGVK)
	realm.SetName("mirror-operator-keycloak-realm")
	realm.SetNamespace(architectNamespace)
	if err := r.Delete(ctx, realm); err != nil && !apierrors.IsNotFound(err) {
		log.FromContext(ctx).Error(err, "failed to delete KeycloakRealmImport")
	}

	kc := &unstructured.Unstructured{}
	kc.SetGroupVersionKind(keycloakGVK)
	kc.SetName("mirror-operator-keycloak")
	kc.SetNamespace(architectNamespace)
	if err := r.Delete(ctx, kc); err != nil && !apierrors.IsNotFound(err) {
		log.FromContext(ctx).Error(err, "failed to delete Keycloak")
	}

	cert := &unstructured.Unstructured{}
	cert.SetGroupVersionKind(certificateGVK)
	cert.SetName("keycloak-certificate")
	cert.SetNamespace(architectNamespace)
	if err := r.Delete(ctx, cert); err != nil && !apierrors.IsNotFound(err) {
		log.FromContext(ctx).Error(err, "failed to delete Keycloak certificate")
	}
}

func (r *DisconnectedPlatformReconciler) extractRHTASRootKeys(ctx context.Context, platform *mirrorv1.DisconnectedPlatform) error {
	securesign := &unstructured.Unstructured{}
	securesign.SetGroupVersionKind(securesignGVK)
	securesign.SetName("mirror-operator-securesign")
	securesign.SetNamespace(architectNamespace)

	if err := r.Get(ctx, client.ObjectKeyFromObject(securesign), securesign); err != nil {
		return err
	}

	status, found, err := unstructured.NestedMap(securesign.Object, "status")
	if err != nil || !found {
		return fmt.Errorf("securesign status not available yet")
	}

	// Check if Ready condition is true
	conditions, found, _ := unstructured.NestedSlice(status, "conditions")
	if !found {
		return fmt.Errorf("securesign conditions not available yet")
	}

	ready := false
	for _, cond := range conditions {
		condMap, ok := cond.(map[string]interface{})
		if !ok {
			continue
		}
		condType, _, _ := unstructured.NestedString(condMap, "type")
		condStatus, _, _ := unstructured.NestedString(condMap, "status")
		if condType == "Ready" && condStatus == "True" {
			ready = true
			break
		}
	}

	if !ready {
		return fmt.Errorf("securesign not ready yet")
	}

	tufURL, found, _ := unstructured.NestedString(status, "tuf", "url")
	if !found || tufURL == "" {
		return fmt.Errorf("TUF URL not found in Securesign status")
	}

	// Get TUF resource to find secret references
	tuf := &unstructured.Unstructured{}
	tuf.SetGroupVersionKind(schema.GroupVersionKind{
		Group:   "rhtas.redhat.com",
		Version: "v1alpha1",
		Kind:    "Tuf",
	})
	tuf.SetName("mirror-operator-securesign")
	tuf.SetNamespace(architectNamespace)

	if err := r.Get(ctx, client.ObjectKeyFromObject(tuf), tuf); err != nil {
		return fmt.Errorf("failed to get TUF resource: %w", err)
	}

	tufStatus, found, _ := unstructured.NestedMap(tuf.Object, "status")
	if !found {
		return fmt.Errorf("TUF status not available yet")
	}

	keys, found, _ := unstructured.NestedSlice(tufStatus, "keys")
	if !found {
		return fmt.Errorf("TUF keys not found in status")
	}

	var fulcioSecretName, fulcioSecretKey, rekorSecretName, rekorSecretKey string
	for _, key := range keys {
		keyMap, ok := key.(map[string]interface{})
		if !ok {
			continue
		}
		keyName, _, _ := unstructured.NestedString(keyMap, "name")
		secretRef, found, _ := unstructured.NestedMap(keyMap, "secretRef")
		if !found {
			continue
		}
		secretName, _, _ := unstructured.NestedString(secretRef, "name")
		secretKey, _, _ := unstructured.NestedString(secretRef, "key")

		if keyName == "fulcio_v1.crt.pem" {
			fulcioSecretName = secretName
			fulcioSecretKey = secretKey
		} else if keyName == "rekor.pub" {
			rekorSecretName = secretName
			rekorSecretKey = secretKey
		}
	}

	if fulcioSecretName == "" || rekorSecretName == "" {
		return fmt.Errorf("Fulcio or Rekor secret references not found in TUF status")
	}

	// Fetch Fulcio root CA from secret
	fulcioSecret := &corev1.Secret{}
	if err := r.Get(ctx, client.ObjectKey{Name: fulcioSecretName, Namespace: architectNamespace}, fulcioSecret); err != nil {
		return fmt.Errorf("failed to get Fulcio secret: %w", err)
	}
	fulcioRootPEM := string(fulcioSecret.Data[fulcioSecretKey])
	if fulcioRootPEM == "" {
		return fmt.Errorf("Fulcio root CA is empty in secret %s", fulcioSecretName)
	}

	// Fetch Rekor public key from secret
	rekorSecret := &corev1.Secret{}
	if err := r.Get(ctx, client.ObjectKey{Name: rekorSecretName, Namespace: architectNamespace}, rekorSecret); err != nil {
		return fmt.Errorf("failed to get Rekor secret: %w", err)
	}
	rekorPubKeyPEM := string(rekorSecret.Data[rekorSecretKey])
	if rekorPubKeyPEM == "" {
		return fmt.Errorf("Rekor public key is empty in secret %s", rekorSecretName)
	}

	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "rhtas-trusted-root",
			Namespace: architectNamespace,
			Labels: map[string]string{
				"app.kubernetes.io/name":       "rhtas-trusted-root",
				"app.kubernetes.io/part-of":    "mirror-operator",
				"app.kubernetes.io/managed-by": "mirror-operator",
			},
		},
		Data: map[string]string{
			"fulcio-root.pem":      fulcioRootPEM,
			"rekor-public-key.pem": rekorPubKeyPEM,
			"tuf-repository-url":   tufURL,
			"extraction-timestamp": time.Now().Format(time.RFC3339),
		},
	}

	existing := &corev1.ConfigMap{}
	if err := r.Get(ctx, client.ObjectKeyFromObject(cm), existing); err == nil {
		if existing.Data["fulcio-root.pem"] == fulcioRootPEM &&
			existing.Data["rekor-public-key.pem"] == rekorPubKeyPEM &&
			existing.Data["tuf-repository-url"] == tufURL {
			cm = existing
		} else {
			cm.ResourceVersion = existing.ResourceVersion
			if err := r.Update(ctx, cm); err != nil {
				return fmt.Errorf("failed to update RHTAS trusted root ConfigMap: %w", err)
			}
		}
	} else if apierrors.IsNotFound(err) {
		if err := r.Create(ctx, cm); err != nil {
			return fmt.Errorf("failed to create RHTAS trusted root ConfigMap: %w", err)
		}
	} else {
		return err
	}

	// Only update RHTASRootKeys if the keys changed
	newFulcioHash := hashString(fulcioRootPEM)
	newRekorHash := hashString(rekorPubKeyPEM)

	// Check if keys changed
	keysChanged := platform.Status.RHTASRootKeys == nil ||
		platform.Status.RHTASRootKeys.FulcioRootHash != newFulcioHash ||
		platform.Status.RHTASRootKeys.RekorKeyHash != newRekorHash ||
		platform.Status.RHTASRootKeys.TUFRepositoryURL != tufURL

	if keysChanged {
		platform.Status.RHTASRootKeys = &mirrorv1.RHTASRootKeysInfo{
			ConfigMap:        "rhtas-trusted-root",
			FulcioRootHash:   newFulcioHash,
			RekorKeyHash:     newRekorHash,
			LastUpdated:      metav1.Now(),
			TUFRepositoryURL: tufURL,
		}
	}

	return nil
}

func hashString(s string) string {
	h := sha256.Sum256([]byte(s))
	return hex.EncodeToString(h[:8])
}

func (r *DisconnectedPlatformReconciler) configureCollectionPipelineSigning(ctx context.Context, platform *mirrorv1.DisconnectedPlatform) error {
	cfg := platform.Spec.Connected.RHTAS
	if cfg == nil || cfg.OIDC == nil || cfg.OIDC.Managed == nil || !cfg.OIDC.Managed.Enabled {
		return nil
	}

	// Get Securesign status for service URLs
	securesign := &unstructured.Unstructured{}
	securesign.SetGroupVersionKind(securesignGVK)
	securesign.SetName("mirror-operator-securesign")
	securesign.SetNamespace(architectNamespace)

	if err := r.Get(ctx, client.ObjectKeyFromObject(securesign), securesign); err != nil {
		return fmt.Errorf("waiting for Securesign to be ready: %w", err)
	}

	status, found, err := unstructured.NestedMap(securesign.Object, "status")
	if err != nil || !found {
		return fmt.Errorf("Securesign status not available yet")
	}

	// Get service URLs from Securesign status
	fulcioURL, _, _ := unstructured.NestedString(status, "fulcio", "url")
	rekorURL, _, _ := unstructured.NestedString(status, "rekor", "url")
	tufURL, _, _ := unstructured.NestedString(status, "tuf", "url")

	if fulcioURL == "" || rekorURL == "" {
		return fmt.Errorf("Fulcio or Rekor URL not available in Securesign status")
	}

	// TUF URL defaults to service URL if not in status
	if tufURL == "" {
		tufURL = "http://tuf.mirror-operator-system.svc"
	}

	// Get Keycloak hostname for OIDC issuer
	kc := &unstructured.Unstructured{}
	kc.SetGroupVersionKind(keycloakGVK)
	kc.SetName("mirror-operator-keycloak")
	kc.SetNamespace(architectNamespace)

	if err := r.Get(ctx, client.ObjectKeyFromObject(kc), kc); err != nil {
		return fmt.Errorf("waiting for Keycloak: %w", err)
	}

	hostname, _, _ := unstructured.NestedString(kc.Object, "spec", "hostname", "hostname")
	if hostname == "" {
		return fmt.Errorf("Keycloak hostname not available")
	}

	oidcIssuer := fmt.Sprintf("https://%s/realms/%s", hostname, cfg.OIDC.Managed.Realm)
	clientID := "trusted-artifact-signer"

	// Retrieve the actual client secret from Keycloak
	// The KeycloakRealmImport created the client, now we need to get its generated secret
	if err := r.updateKeycloakClientSecret(ctx, hostname, clientID, cfg.OIDC.Managed.Realm); err != nil {
		return fmt.Errorf("failed to retrieve Keycloak client secret: %w", err)
	}

	// Configure email protocol mapper for service account tokens
	if err := r.configureKeycloakEmailMapper(ctx, hostname, clientID, cfg.OIDC.Managed.Realm); err != nil {
		return fmt.Errorf("failed to configure Keycloak email mapper: %w", err)
	}

	// Update all CollectionPipelines with keyless signing configuration
	pipelines := &mirrorv1.CollectionPipelineList{}
	if err := r.List(ctx, pipelines); err != nil {
		return fmt.Errorf("failed to list CollectionPipelines: %w", err)
	}

	for _, pipeline := range pipelines.Items {
		if pipeline.Spec.Signing == nil {
			pipeline.Spec.Signing = &mirrorv1.CosignSigningConfig{}
		}

		pipeline.Spec.Signing.Keyless = &mirrorv1.KeylessSigningConfig{
			FulcioURL:    fulcioURL,
			RekorURL:     rekorURL,
			TUFURL:       tufURL,
			OIDCIssuer:   oidcIssuer,
			OIDCClientID: clientID,
			OIDCClientSecret: &corev1.LocalObjectReference{
				Name: "mirror-operator-keycloak-client-secret",
			},
		}

		if err := r.Update(ctx, &pipeline); err != nil {
			log.FromContext(ctx).Error(err, "failed to update CollectionPipeline signing config", "pipeline", pipeline.Name)
		}
	}

	log.FromContext(ctx).Info("Configured keyless signing for CollectionPipelines", "fulcioURL", fulcioURL, "rekorURL", rekorURL, "tufURL", tufURL)
	return nil
}

func (r *DisconnectedPlatformReconciler) ensureKeycloakOIDCClient(ctx context.Context, hostname, realm, adminUser, adminPassword, clientID string) (string, error) {
	// This is a simplified implementation - in production you'd use Keycloak admin API
	// For now, we'll generate a client secret and assume the client is created via KeycloakRealmImport
	// The KeycloakRealmImport should include the sigstore client configuration

	// Check if we already have a client secret stored
	existing := &corev1.Secret{}
	err := r.Get(ctx, client.ObjectKey{Name: "sigstore-client-secret-cache", Namespace: architectNamespace}, existing)
	if err == nil {
		return string(existing.Data["secret"]), nil
	}

	// Generate new secret
	clientSecret := generateRandomString(32)

	// Cache it
	cache := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "sigstore-client-secret-cache",
			Namespace: architectNamespace,
		},
		StringData: map[string]string{
			"secret": clientSecret,
		},
	}
	if err := r.Create(ctx, cache); err != nil && !apierrors.IsAlreadyExists(err) {
		return "", err
	}

	return clientSecret, nil
}

// ensureProxySecret creates the shared-secret Kubernetes Secret used by
// OAA_AUTH_MODE=proxy. The secret is created once and preserved on subsequent
// reconciles so the backend and sidecar stay in sync across pod restarts.
func (r *DisconnectedPlatformReconciler) ensureProxySecret(ctx context.Context, platform *mirrorv1.DisconnectedPlatform) error {
	existing := &corev1.Secret{}
	err := r.Get(ctx, client.ObjectKey{Namespace: architectNamespace, Name: architectProxySecret}, existing)
	if err == nil {
		return nil
	}
	if !apierrors.IsNotFound(err) {
		return fmt.Errorf("checking proxy secret: %w", err)
	}
	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: architectProxySecret, Namespace: architectNamespace},
		StringData: map[string]string{architectProxySecretKey: generateRandomString(32)},
	}
	if err := ctrl.SetControllerReference(platform, secret, r.Scheme); err != nil {
		return fmt.Errorf("setting owner reference on proxy secret: %w", err)
	}
	return r.Create(ctx, secret)
}

func generateRandomString(length int) string {
	const charset = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789"
	b := make([]byte, length)
	for i := range b {
		b[i] = charset[i%len(charset)]
	}
	return string(b)
}

func (r *DisconnectedPlatformReconciler) ensureOperatorGroup(ctx context.Context, op operatorDef) error {
	// Skip creating OperatorGroup for openshift-operators namespace
	// as it already has the global-operators OperatorGroup for all-namespace operators
	if op.ns == "openshift-operators" {
		return nil
	}

	// Check if any OperatorGroup already exists in the namespace.
	list := &unstructured.UnstructuredList{}
	list.SetGroupVersionKind(operatorGroupGVK)
	if err := r.List(ctx, list, client.InNamespace(op.ns)); err == nil && len(list.Items) > 0 {
		return nil
	}

	og := &unstructured.Unstructured{}
	og.SetGroupVersionKind(operatorGroupGVK)
	og.SetName("mirror-operator-" + op.name)
	og.SetNamespace(op.ns)
	unstructured.SetNestedStringSlice(og.Object, []string{op.ns}, "spec", "targetNamespaces")

	return r.Create(ctx, og)
}

func (r *DisconnectedPlatformReconciler) ensureSubscription(ctx context.Context, platform *mirrorv1.DisconnectedPlatform, op operatorDef, cfg *mirrorv1.OLMSubscriptionConfig) error {
	sub := &unstructured.Unstructured{}
	sub.SetGroupVersionKind(subscriptionGVK)
	sub.SetName("mirror-operator-" + op.name)
	sub.SetNamespace(op.ns)

	if err := r.Get(ctx, client.ObjectKeyFromObject(sub), sub); err == nil {
		if err := r.ensureSubscriptionCABundle(ctx, sub); err != nil {
			return err
		}
		httpProxy, httpsProxy, noProxy := r.getClusterProxy(ctx)
		return r.reconcileSubscriptionProxy(ctx, sub, httpProxy, httpsProxy, noProxy)
	} else if !apierrors.IsNotFound(err) {
		return err
	}

	channel := op.channel
	if cfg != nil && cfg.Channel != "" {
		channel = cfg.Channel
	}
	catalog := op.catalog
	if cfg != nil && cfg.CatalogSource != "" {
		catalog = cfg.CatalogSource
	}
	catalogNS := op.catalogNS
	if cfg != nil && cfg.CatalogSourceNS != "" {
		catalogNS = cfg.CatalogSourceNS
	}
	approval := "Automatic"
	if cfg != nil && cfg.ApprovalStrategy != "" {
		approval = cfg.ApprovalStrategy
	}

	sub = &unstructured.Unstructured{}
	sub.SetGroupVersionKind(subscriptionGVK)
	sub.SetName("mirror-operator-" + op.name)
	sub.SetNamespace(op.ns)
	unstructured.SetNestedField(sub.Object, op.pkg, "spec", "name")
	unstructured.SetNestedField(sub.Object, channel, "spec", "channel")
	unstructured.SetNestedField(sub.Object, catalog, "spec", "source")
	unstructured.SetNestedField(sub.Object, catalogNS, "spec", "sourceNamespace")
	unstructured.SetNestedField(sub.Object, approval, "spec", "installPlanApproval")

	if cfg != nil && cfg.StartingCSV != "" {
		unstructured.SetNestedField(sub.Object, cfg.StartingCSV, "spec", "startingCSV")
	}

	httpProxy, httpsProxy, noProxy := r.getClusterProxy(ctx)
	envSlice := []interface{}{}
	if proxyEnv := proxyEnvForSubscription(httpProxy, httpsProxy, noProxy); len(proxyEnv) > 0 {
		for _, e := range proxyEnv {
			envSlice = append(envSlice, e)
		}
	}

	caData, _ := r.getClusterCABundleData(ctx)
	if len(caData) > 0 {
		if err := r.ensureClusterCABundleInNamespace(ctx, op.ns); err != nil {
			return fmt.Errorf("ensuring cluster CA bundle in %s: %w", op.ns, err)
		}
		envSlice = append(envSlice, map[string]interface{}{"name": "SSL_CERT_FILE", "value": clusterCAFilePath})
		unstructured.SetNestedSlice(sub.Object, []interface{}{
			map[string]interface{}{
				"name": clusterCAVolumeName,
				"configMap": map[string]interface{}{
					"name": clusterCABundleName,
				},
			},
		}, "spec", "config", "volumes")
		unstructured.SetNestedSlice(sub.Object, []interface{}{
			map[string]interface{}{
				"name":      clusterCAVolumeName,
				"mountPath": clusterCAMountPath,
				"readOnly":  true,
			},
		}, "spec", "config", "volumeMounts")
	}

	if len(envSlice) > 0 {
		unstructured.SetNestedSlice(sub.Object, envSlice, "spec", "config", "env")
	}

	// Set owner reference so the Subscription is garbage-collected when the
	// DisconnectedPlatform CR is deleted (cluster-scoped owner → any namespace).
	// Skip when the platform has no UID yet (e.g. unit-test stubs).
	if platform.UID != "" {
		if err := ctrl.SetControllerReference(platform, sub, r.Scheme); err != nil {
			return fmt.Errorf("setting owner reference on subscription %s: %w", sub.GetName(), err)
		}
	}

	return r.Create(ctx, sub)
}

func (r *DisconnectedPlatformReconciler) ensureSubscriptionCABundle(ctx context.Context, sub *unstructured.Unstructured) error {
	caData, _ := r.getClusterCABundleData(ctx)
	if len(caData) == 0 {
		return nil
	}

	volumes, _, _ := unstructured.NestedSlice(sub.Object, "spec", "config", "volumes")
	for _, v := range volumes {
		if vm, ok := v.(map[string]interface{}); ok {
			if vm["name"] == clusterCAVolumeName {
				return nil
			}
		}
	}

	if err := r.ensureClusterCABundleInNamespace(ctx, sub.GetNamespace()); err != nil {
		return fmt.Errorf("ensuring cluster CA bundle in %s: %w", sub.GetNamespace(), err)
	}

	envs, _, _ := unstructured.NestedSlice(sub.Object, "spec", "config", "env")
	envs = append(envs, map[string]interface{}{"name": "SSL_CERT_FILE", "value": clusterCAFilePath})
	unstructured.SetNestedSlice(sub.Object, envs, "spec", "config", "env")

	volumes = append(volumes, map[string]interface{}{
		"name": clusterCAVolumeName,
		"configMap": map[string]interface{}{
			"name": clusterCABundleName,
		},
	})
	unstructured.SetNestedSlice(sub.Object, volumes, "spec", "config", "volumes")

	mounts, _, _ := unstructured.NestedSlice(sub.Object, "spec", "config", "volumeMounts")
	mounts = append(mounts, map[string]interface{}{
		"name":      clusterCAVolumeName,
		"mountPath": clusterCAMountPath,
		"readOnly":  true,
	})
	unstructured.SetNestedSlice(sub.Object, mounts, "spec", "config", "volumeMounts")

	return r.Update(ctx, sub)
}

// reconcileSubscriptionProxy ensures the proxy env vars on an existing Subscription
// match the current cluster proxy configuration. It replaces stale values and removes
// vars that are no longer needed, making a single Update call only when changes are
// required.
func (r *DisconnectedPlatformReconciler) reconcileSubscriptionProxy(ctx context.Context, sub *unstructured.Unstructured, httpProxy, httpsProxy, noProxy string) error {
	desired := proxyEnvForSubscription(httpProxy, httpsProxy, noProxy)

	current, _, _ := unstructured.NestedSlice(sub.Object, "spec", "config", "env")

	// Split current envs into proxy and non-proxy entries.
	var nonProxy []interface{}
	var currentProxy []interface{}
	for _, e := range current {
		em, ok := e.(map[string]interface{})
		if !ok {
			continue
		}
		name, _ := em["name"].(string)
		if name == "HTTP_PROXY" || name == "HTTPS_PROXY" || name == "NO_PROXY" {
			currentProxy = append(currentProxy, e)
		} else {
			nonProxy = append(nonProxy, e)
		}
	}

	// Check whether the proxy section already matches desired state.
	if len(currentProxy) == len(desired) {
		match := true
		for i, d := range desired {
			dm := map[string]interface{}{"name": d["name"], "value": d["value"]}
			cm, ok := currentProxy[i].(map[string]interface{})
			if !ok || cm["name"] != dm["name"] || cm["value"] != dm["value"] {
				match = false
				break
			}
		}
		if match {
			return nil
		}
	}

	// Rebuild env list with desired proxy vars appended after non-proxy vars.
	newEnvs := nonProxy
	for _, pe := range desired {
		newEnvs = append(newEnvs, pe)
	}

	if err := unstructured.SetNestedSlice(sub.Object, newEnvs, "spec", "config", "env"); err != nil {
		return err
	}
	log.FromContext(ctx).Info("Reconciling proxy env vars on subscription", "name", sub.GetName(), "namespace", sub.GetNamespace())
	return r.Update(ctx, sub)
}

func (r *DisconnectedPlatformReconciler) ensureOwnSubscriptionConfig(ctx context.Context) error {
	logger := log.FromContext(ctx)

	subList := &unstructured.UnstructuredList{}
	subList.SetGroupVersionKind(schema.GroupVersionKind{
		Group:   subscriptionGVK.Group,
		Version: subscriptionGVK.Version,
		Kind:    subscriptionGVK.Kind + "List",
	})
	if err := r.List(ctx, subList, client.InNamespace(architectNamespace)); err != nil {
		return fmt.Errorf("listing subscriptions: %w", err)
	}

	for i := range subList.Items {
		sub := &subList.Items[i]
		pkgName, _, _ := unstructured.NestedString(sub.Object, "spec", "name")
		if pkgName != "mirror-operator" {
			continue
		}

		// Auto-populate MirrorOperatorCatalog on the platform spec so the
		// CollectionPipeline imageset injection mirrors the right catalog image
		// and the import script generates the correct CatalogSource/Subscription.
		if err := r.syncMirrorOperatorCatalogFromSubscription(ctx, sub); err != nil {
			logger.Error(err, "failed to sync mirror-operator catalog source from subscription")
		}

		if err := r.ensureSubscriptionCABundle(ctx, sub); err != nil {
			return fmt.Errorf("ensuring CA bundle on own subscription: %w", err)
		}

		httpProxy, httpsProxy, noProxy := r.getClusterProxy(ctx)
		return r.reconcileSubscriptionProxy(ctx, sub, httpProxy, httpsProxy, noProxy)
	}

	return nil
}

// syncMirrorOperatorCatalogFromSubscription reads the catalog source that
// mirror-operator was actually installed from (community-operators or a custom
// catalog) and stores the catalog image in platform.Spec.Connected.MirrorOperatorCatalog
// so the CollectionPipeline imageset injection mirrors the right catalog and the
// import script generates a matching CatalogSource + Subscription.
func (r *DisconnectedPlatformReconciler) syncMirrorOperatorCatalogFromSubscription(ctx context.Context, sub *unstructured.Unstructured) error {
	sourceCS, _, _ := unstructured.NestedString(sub.Object, "spec", "source")
	channel, _, _ := unstructured.NestedString(sub.Object, "spec", "channel")

	// community-operators is the default — no override needed.
	if sourceCS == "" || sourceCS == "community-operators" {
		return nil
	}

	// Look up the CatalogSource image for the custom source.
	cs := &unstructured.Unstructured{}
	cs.SetGroupVersionKind(schema.GroupVersionKind{Group: "operators.coreos.com", Version: "v1alpha1", Kind: "CatalogSource"})
	csNS, _, _ := unstructured.NestedString(sub.Object, "spec", "sourceNamespace")
	if csNS == "" {
		csNS = "openshift-marketplace"
	}
	if err := r.Get(ctx, client.ObjectKey{Name: sourceCS, Namespace: csNS}, cs); err != nil {
		return client.IgnoreNotFound(err)
	}
	catalogImage, _, _ := unstructured.NestedString(cs.Object, "spec", "image")
	if catalogImage == "" {
		return nil
	}

	// Update the platform spec so the collection pipeline picks it up.
	platformList := &mirrorv1.DisconnectedPlatformList{}
	if err := r.List(ctx, platformList); err != nil || len(platformList.Items) == 0 {
		return nil
	}
	platform := &platformList.Items[0]
	if platform.Spec.Connected == nil {
		return nil
	}
	needsUpdate := platform.Spec.Connected.MirrorOperatorCatalog != catalogImage
	needsChannel := channel != "" && platform.Spec.Connected.MirrorOperatorChannel != channel
	if !needsUpdate && !needsChannel {
		return nil
	}
	if needsUpdate {
		platform.Spec.Connected.MirrorOperatorCatalog = catalogImage
	}
	if needsChannel {
		platform.Spec.Connected.MirrorOperatorChannel = channel
	}
	log.FromContext(ctx).Info("Syncing mirror-operator catalog source from subscription",
		"catalogImage", catalogImage, "channel", channel, "source", sourceCS)
	return r.Update(ctx, platform)
}

func (r *DisconnectedPlatformReconciler) ensureOSUSPullSecret(ctx context.Context) error {
	logger := log.FromContext(ctx)
	osusNamespace := "openshift-update-service"

	sourceSecret := &corev1.Secret{}
	if err := r.Get(ctx, client.ObjectKey{Name: "pull-secret", Namespace: architectNamespace}, sourceSecret); err != nil {
		return fmt.Errorf("failed to get pull-secret from %s: %w", architectNamespace, err)
	}

	targetSecret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "pull-secret",
			Namespace: osusNamespace,
		},
		Data: sourceSecret.Data,
		Type: sourceSecret.Type,
	}

	existing := &corev1.Secret{}
	if err := r.Get(ctx, client.ObjectKeyFromObject(targetSecret), existing); err == nil {
		if string(existing.Data[".dockerconfigjson"]) != string(sourceSecret.Data[".dockerconfigjson"]) {
			existing.Data = sourceSecret.Data
			if err := r.Update(ctx, existing); err != nil {
				return err
			}
		}
	} else if apierrors.IsNotFound(err) {
		if err := r.Create(ctx, targetSecret); err != nil {
			return err
		}
	} else {
		return err
	}

	// Link pull secret to default SA so UpdateService pods can pull graph images
	sa := &corev1.ServiceAccount{}
	if err := r.Get(ctx, client.ObjectKey{Name: "default", Namespace: osusNamespace}, sa); err != nil {
		return fmt.Errorf("failed to get default SA in %s: %w", osusNamespace, err)
	}

	hasSecret := false
	for _, s := range sa.ImagePullSecrets {
		if s.Name == "pull-secret" {
			hasSecret = true
			break
		}
	}
	if !hasSecret {
		sa.ImagePullSecrets = append(sa.ImagePullSecrets, corev1.LocalObjectReference{Name: "pull-secret"})
		if err := r.Update(ctx, sa); err != nil {
			return fmt.Errorf("failed to link pull-secret to default SA: %w", err)
		}
	}

	// Merge Quay robot credentials into the cluster-level pull secret
	// (openshift-config/pull-secret). The OSUS operator creates its own pull
	// secret from the cluster pull secret, so adding Quay creds here ensures
	// the OSUS graph-builder can authenticate to the mirror registry.
	robotUser, robotToken, err := r.getQuayRobotCredentials(ctx)
	if err != nil {
		logger.V(1).Info("Quay robot credentials not available yet, skipping cluster pull secret merge")
		return nil
	}

	quayRegistry := &unstructured.Unstructured{}
	quayRegistry.SetGroupVersionKind(schema.GroupVersionKind{
		Group:   "quay.redhat.com",
		Version: "v1",
		Kind:    "QuayRegistry",
	})
	if err := r.Get(ctx, types.NamespacedName{Name: "mirror-operator-quay", Namespace: architectNamespace}, quayRegistry); err != nil {
		logger.V(1).Info("QuayRegistry not found, skipping cluster pull secret merge")
		return nil
	}

	quayHostname, err := r.getQuayHostname(ctx, quayRegistry)
	if err != nil || quayHostname == "" {
		logger.V(1).Info("Quay hostname not available yet, skipping cluster pull secret merge")
		return nil
	}

	clusterPullSecret := &corev1.Secret{}
	if err := r.Get(ctx, client.ObjectKey{Name: "pull-secret", Namespace: "openshift-config"}, clusterPullSecret); err != nil {
		return fmt.Errorf("failed to get cluster pull-secret: %w", err)
	}

	var cfg map[string]interface{}
	if err := json.Unmarshal(clusterPullSecret.Data[".dockerconfigjson"], &cfg); err != nil {
		return fmt.Errorf("failed to parse cluster pull-secret: %w", err)
	}

	auths, _ := cfg["auths"].(map[string]interface{})
	if auths == nil {
		auths = make(map[string]interface{})
	}

	authValue := base64.StdEncoding.EncodeToString([]byte(robotUser + ":" + robotToken))
	if existing, exists := auths[quayHostname]; exists {
		if existingMap, ok := existing.(map[string]interface{}); ok && existingMap["auth"] == authValue {
			return nil
		}
	}
	auths[quayHostname] = map[string]interface{}{
		"auth": authValue,
	}
	cfg["auths"] = auths

	merged, err := json.Marshal(cfg)
	if err != nil {
		return fmt.Errorf("failed to marshal cluster pull-secret: %w", err)
	}

	clusterPullSecret.Data[".dockerconfigjson"] = merged
	if err := r.Update(ctx, clusterPullSecret); err != nil {
		return fmt.Errorf("failed to update cluster pull-secret: %w", err)
	}
	logger.Info("Updated Quay credentials in cluster pull-secret", "quayHost", quayHostname)

	return nil
}

func (r *DisconnectedPlatformReconciler) ensureUpdateService(ctx context.Context, platform *mirrorv1.DisconnectedPlatform) error {
	logger := log.FromContext(ctx)

	// Guard: graph-data only exists in Quay after at least one collection has completed.
	// Creating the UpdateService before graph-data is mirrored causes OSUS pods to fail
	// on startup because the referenced graphDataImage tag does not yet exist.
	if platform.Status.LastCollection == nil {
		logger.V(1).Info("No completed collections yet, skipping UpdateService provisioning until graph-data is available")
		return nil
	}

	quayRegistry := &unstructured.Unstructured{}
	quayRegistry.SetGroupVersionKind(schema.GroupVersionKind{
		Group: "quay.redhat.com", Version: "v1", Kind: "QuayRegistry",
	})
	if err := r.Get(ctx, types.NamespacedName{Name: "mirror-operator-quay", Namespace: architectNamespace}, quayRegistry); err != nil {
		logger.V(1).Info("QuayRegistry not found, skipping UpdateService")
		return nil
	}

	quayHostname, err := r.getQuayHostname(ctx, quayRegistry)
	if err != nil || quayHostname == "" {
		logger.V(1).Info("Quay hostname not available yet, skipping UpdateService")
		return nil
	}

	orgName := "mirror"
	if platform.Spec.Connected.Quay != nil && platform.Spec.Connected.Quay.Managed != nil && platform.Spec.Connected.Quay.Managed.OrganizationName != "" {
		orgName = platform.Spec.Connected.Quay.Managed.OrganizationName
	}

	us := &unstructured.Unstructured{}
	us.SetGroupVersionKind(schema.GroupVersionKind{
		Group: "updateservice.operator.openshift.io", Version: "v1", Kind: "UpdateService",
	})
	us.SetName("update-service-oc-mirror")
	us.SetNamespace("openshift-update-service")

	desired := map[string]interface{}{
		"graphDataImage": quayHostname + "/" + orgName + "/openshift/graph-image:latest",
		"releases":       quayHostname + "/" + orgName + "/openshift/release-images",
		"replicas":       int64(2),
	}

	existing := &unstructured.Unstructured{}
	existing.SetGroupVersionKind(us.GroupVersionKind())
	if err := r.Get(ctx, client.ObjectKeyFromObject(us), existing); err == nil {
		currentSpec, _, _ := unstructured.NestedMap(existing.Object, "spec")
		needsUpdate := false
		for k, v := range desired {
			if fmt.Sprintf("%v", currentSpec[k]) != fmt.Sprintf("%v", v) {
				needsUpdate = true
				break
			}
		}
		if needsUpdate {
			if err := unstructured.SetNestedField(existing.Object, desired, "spec"); err != nil {
				return err
			}
			if err := r.Update(ctx, existing); err != nil {
				return fmt.Errorf("failed to update UpdateService: %w", err)
			}
			logger.Info("Updated UpdateService CR")
		}
		return nil
	} else if !apierrors.IsNotFound(err) {
		return err
	}

	us.Object["spec"] = desired
	if err := r.Create(ctx, us); err != nil {
		return fmt.Errorf("failed to create UpdateService: %w", err)
	}
	logger.Info("Created UpdateService CR", "releases", desired["releases"])
	return nil
}

// ensurePipelineOSUSAccess grants the pipeline SA read access to UpdateService
// resources so the mirror-from-intermediate task can discover the OSUS policy engine URI.
func (r *DisconnectedPlatformReconciler) ensurePipelineOSUSAccess(ctx context.Context) error {
	crName := "mirror-operator-pipeline-osus-reader"

	cr := &unstructured.Unstructured{}
	cr.SetGroupVersionKind(schema.GroupVersionKind{
		Group: "rbac.authorization.k8s.io", Version: "v1", Kind: "ClusterRole",
	})
	cr.SetName(crName)
	unstructured.SetNestedSlice(cr.Object, []interface{}{
		map[string]interface{}{
			"apiGroups": []interface{}{"updateservice.operator.openshift.io"},
			"resources": []interface{}{"updateservices"},
			"verbs":     []interface{}{"get", "list", "watch"},
		},
	}, "rules")

	existing := &unstructured.Unstructured{}
	existing.SetGroupVersionKind(cr.GroupVersionKind())
	if err := r.Get(ctx, client.ObjectKeyFromObject(cr), existing); apierrors.IsNotFound(err) {
		if err := r.Create(ctx, cr); err != nil {
			return fmt.Errorf("failed to create ClusterRole %s: %w", crName, err)
		}
	} else if err != nil {
		return err
	}

	crb := &unstructured.Unstructured{}
	crb.SetGroupVersionKind(schema.GroupVersionKind{
		Group: "rbac.authorization.k8s.io", Version: "v1", Kind: "ClusterRoleBinding",
	})
	crb.SetName(crName)
	unstructured.SetNestedSlice(crb.Object, []interface{}{
		map[string]interface{}{
			"kind":      "ServiceAccount",
			"name":      "pipeline",
			"namespace": architectNamespace,
		},
	}, "subjects")
	unstructured.SetNestedMap(crb.Object, map[string]interface{}{
		"kind":     "ClusterRole",
		"name":     crName,
		"apiGroup": "rbac.authorization.k8s.io",
	}, "roleRef")

	existingCRB := &unstructured.Unstructured{}
	existingCRB.SetGroupVersionKind(crb.GroupVersionKind())
	if err := r.Get(ctx, client.ObjectKeyFromObject(crb), existingCRB); apierrors.IsNotFound(err) {
		if err := r.Create(ctx, crb); err != nil {
			return fmt.Errorf("failed to create ClusterRoleBinding %s: %w", crName, err)
		}
	} else if err != nil {
		return err
	}

	return nil
}

const (
	architectPort           = 4000
	frontendPort            = 8080
	architectProxySecret    = "airgap-architect-proxy-secret"
	architectProxySecretKey = "OAA_PROXY_SHARED_SECRET"
)

var (
	deploymentGVK = schema.GroupVersionKind{
		Group:   "apps",
		Version: "v1",
		Kind:    "Deployment",
	}
	serviceGVK = schema.GroupVersionKind{
		Group:   "",
		Version: "v1",
		Kind:    "Service",
	}
	routeGVK = schema.GroupVersionKind{
		Group:   "route.openshift.io",
		Version: "v1",
		Kind:    "Route",
	}
)

func getPullSecretReference(cfg *mirrorv1.AirgapArchitectConfig) (name, namespace string) {
	if cfg != nil && cfg.PullSecret != nil && cfg.PullSecret.Name != "" {
		return cfg.PullSecret.Name, architectNamespace
	}
	return defaultPullSecretName, defaultPullSecretNS
}

func (r *DisconnectedPlatformReconciler) ensureArchitectServiceAccount(ctx context.Context, platform *mirrorv1.DisconnectedPlatform) error {
	saName := "airgap-architect-backend"

	// Create ServiceAccount
	sa := &corev1.ServiceAccount{
		ObjectMeta: metav1.ObjectMeta{
			Name:      saName,
			Namespace: architectNamespace,
			Labels: map[string]string{
				"app.kubernetes.io/name":       "airgap-architect",
				"app.kubernetes.io/component":  "backend",
				"app.kubernetes.io/part-of":    "mirror-operator",
				"app.kubernetes.io/managed-by": "mirror-operator",
			},
		},
	}

	existing := &corev1.ServiceAccount{}
	if err := r.Get(ctx, client.ObjectKeyFromObject(sa), existing); apierrors.IsNotFound(err) {
		if err := r.Create(ctx, sa); err != nil {
			return fmt.Errorf("failed to create ServiceAccount: %w", err)
		}
	}

	// Create Role with permissions for CollectionPipeline and related resources
	role := &unstructured.Unstructured{}
	role.SetGroupVersionKind(schema.GroupVersionKind{
		Group:   "rbac.authorization.k8s.io",
		Version: "v1",
		Kind:    "Role",
	})
	role.SetName(saName)
	role.SetNamespace(architectNamespace)
	role.SetLabels(sa.Labels)

	unstructured.SetNestedSlice(role.Object, []interface{}{
		map[string]interface{}{
			"apiGroups": []interface{}{"mirror.mirror.mathianasj.github.com"},
			"resources": []interface{}{"collectionpipelines", "mirrorimports", "disconnectedplatforms"},
			"verbs":     []interface{}{"get", "list", "watch", "create", "update", "patch", "delete"},
		},
		map[string]interface{}{
			"apiGroups": []interface{}{"mirror.mirror.mathianasj.github.com"},
			"resources": []interface{}{"collectionpipelines/status", "mirrorimports/status", "disconnectedplatforms/status"},
			"verbs":     []interface{}{"get", "list", "watch"},
		},
		map[string]interface{}{
			"apiGroups": []interface{}{""},
			"resources": []interface{}{"configmaps", "secrets"},
			"verbs":     []interface{}{"get", "list", "watch"},
		},
		map[string]interface{}{
			"apiGroups": []interface{}{""},
			"resources": []interface{}{"persistentvolumeclaims"},
			"verbs":     []interface{}{"get", "list", "create", "delete"},
		},
		map[string]interface{}{
			"apiGroups": []interface{}{""},
			"resources": []interface{}{"pods"},
			"verbs":     []interface{}{"get", "list", "create", "delete"},
		},
		map[string]interface{}{
			"apiGroups": []interface{}{""},
			"resources": []interface{}{"services"},
			"verbs":     []interface{}{"get", "create", "delete"},
		},
	}, "rules")

	existingRole := &unstructured.Unstructured{}
	existingRole.SetGroupVersionKind(role.GroupVersionKind())
	if err := r.Get(ctx, client.ObjectKeyFromObject(role), existingRole); apierrors.IsNotFound(err) {
		if err := r.Create(ctx, role); err != nil {
			return fmt.Errorf("failed to create Role: %w", err)
		}
	} else if err == nil {
		// Update existing role
		role.SetResourceVersion(existingRole.GetResourceVersion())
		if err := r.Update(ctx, role); err != nil {
			return fmt.Errorf("failed to update Role: %w", err)
		}
	}

	// Create RoleBinding
	rb := &unstructured.Unstructured{}
	rb.SetGroupVersionKind(schema.GroupVersionKind{
		Group:   "rbac.authorization.k8s.io",
		Version: "v1",
		Kind:    "RoleBinding",
	})
	rb.SetName(saName)
	rb.SetNamespace(architectNamespace)
	rb.SetLabels(sa.Labels)

	unstructured.SetNestedSlice(rb.Object, []interface{}{
		map[string]interface{}{
			"kind":      "ServiceAccount",
			"name":      saName,
			"namespace": architectNamespace,
		},
	}, "subjects")

	unstructured.SetNestedMap(rb.Object, map[string]interface{}{
		"kind":     "Role",
		"name":     saName,
		"apiGroup": "rbac.authorization.k8s.io",
	}, "roleRef")

	existingRB := &unstructured.Unstructured{}
	existingRB.SetGroupVersionKind(rb.GroupVersionKind())
	if err := r.Get(ctx, client.ObjectKeyFromObject(rb), existingRB); apierrors.IsNotFound(err) {
		if err := r.Create(ctx, rb); err != nil {
			return fmt.Errorf("failed to create RoleBinding: %w", err)
		}
	}

	return nil
}

func (r *DisconnectedPlatformReconciler) ensurePullSecret(ctx context.Context, secretName, sourceNamespace string) error {
	// If using custom pull secret in operator namespace, assume it already exists
	if sourceNamespace == architectNamespace {
		return nil
	}

	// Copy pull secret from source namespace to operator namespace
	sourceSecret := &corev1.Secret{}
	if err := r.Get(ctx, client.ObjectKey{Name: secretName, Namespace: sourceNamespace}, sourceSecret); err != nil {
		return fmt.Errorf("failed to get pull secret from %s/%s: %w", sourceNamespace, secretName, err)
	}

	targetSecret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      secretName,
			Namespace: architectNamespace,
		},
		Data: sourceSecret.Data,
		Type: sourceSecret.Type,
	}

	existing := &corev1.Secret{}
	if err := r.Get(ctx, client.ObjectKeyFromObject(targetSecret), existing); err == nil {
		// Secret already exists, merge with existing to preserve Quay credentials
		merged, changed, err := r.mergePullSecrets(existing.Data[pullSecretKey], sourceSecret.Data[pullSecretKey])
		if err != nil {
			return fmt.Errorf("failed to merge pull secrets: %w", err)
		}

		// After merging, also ensure Quay credentials are added if managed Quay is enabled
		mergedWithQuay, quayChanged, err := r.addQuayCredentialsIfNeeded(ctx, merged)
		if err != nil {
			log.FromContext(ctx).Error(err, "failed to add Quay credentials to pull-secret")
			// Don't fail the whole reconcile, just log
		} else {
			merged = mergedWithQuay
			changed = changed || quayChanged
		}

		if changed {
			targetSecret.ResourceVersion = existing.ResourceVersion
			targetSecret.Data[pullSecretKey] = merged
			if err := r.Update(ctx, targetSecret); err != nil {
				return err
			}
			// Trigger pod restart by deleting pods (deployment will recreate them with updated secret)
			return r.restartBackendPods(ctx)
		}
		return nil
	} else if !apierrors.IsNotFound(err) {
		return err
	}

	// Creating new secret - also add Quay credentials if needed
	quayEnhanced, _, err := r.addQuayCredentialsIfNeeded(ctx, targetSecret.Data[pullSecretKey])
	if err != nil {
		log.FromContext(ctx).Error(err, "failed to add Quay credentials during create")
	} else {
		targetSecret.Data[pullSecretKey] = quayEnhanced
	}

	return r.Create(ctx, targetSecret)
}

func (r *DisconnectedPlatformReconciler) ensureClusterCABundle(ctx context.Context) error {
	return r.ensureClusterCABundleInNamespace(ctx, architectNamespace)
}

func (r *DisconnectedPlatformReconciler) ensureClusterCABundleInNamespace(ctx context.Context, namespace string) error {
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      clusterCABundleName,
			Namespace: namespace,
			Labels: map[string]string{
				"config.openshift.io/inject-trusted-cabundle": "true",
			},
		},
	}

	existing := &corev1.ConfigMap{}
	if err := r.Get(ctx, client.ObjectKeyFromObject(cm), existing); err == nil {
		if existing.Labels["config.openshift.io/inject-trusted-cabundle"] == "true" {
			return nil
		}
		if existing.Labels == nil {
			existing.Labels = make(map[string]string)
		}
		existing.Labels["config.openshift.io/inject-trusted-cabundle"] = "true"
		return r.Update(ctx, existing)
	} else if !apierrors.IsNotFound(err) {
		return err
	}
	return r.Create(ctx, cm)
}

func (r *DisconnectedPlatformReconciler) getClusterCABundleData(ctx context.Context) ([]byte, error) {
	cm := &corev1.ConfigMap{}
	if err := r.Get(ctx, client.ObjectKey{Name: clusterCABundleName, Namespace: architectNamespace}, cm); err != nil {
		return nil, err
	}
	caData, ok := cm.Data[clusterCABundleKey]
	if !ok || caData == "" {
		return nil, fmt.Errorf("cluster CA bundle ConfigMap has no %s key", clusterCABundleKey)
	}
	return []byte(caData), nil
}

func (r *DisconnectedPlatformReconciler) ensureServiceCAConfigMap(ctx context.Context) error {
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      serviceCAConfigMap,
			Namespace: architectNamespace,
			Annotations: map[string]string{
				"service.beta.openshift.io/inject-cabundle": "true",
			},
		},
	}
	existing := &corev1.ConfigMap{}
	if err := r.Get(ctx, client.ObjectKeyFromObject(cm), existing); err == nil {
		if existing.Annotations["service.beta.openshift.io/inject-cabundle"] == "true" {
			return nil
		}
		if existing.Annotations == nil {
			existing.Annotations = make(map[string]string)
		}
		existing.Annotations["service.beta.openshift.io/inject-cabundle"] = "true"
		return r.Update(ctx, existing)
	} else if !apierrors.IsNotFound(err) {
		return err
	}
	return r.Create(ctx, cm)
}

func (r *DisconnectedPlatformReconciler) ensureCombinedCABundle(ctx context.Context) error {
	logger := log.FromContext(ctx)

	if err := r.ensureServiceCAConfigMap(ctx); err != nil {
		logger.V(1).Info("service CA ConfigMap not yet available", "error", err)
	}

	clusterCA, _ := r.getClusterCABundleData(ctx)
	serviceCA := ""
	serviceCACM := &corev1.ConfigMap{}
	if err := r.Get(ctx, client.ObjectKey{Name: serviceCAConfigMap, Namespace: architectNamespace}, serviceCACM); err == nil {
		serviceCA = serviceCACM.Data[serviceCAKey]
	}

	combined := string(clusterCA)
	if serviceCA != "" {
		if combined != "" {
			combined += "\n"
		}
		combined += serviceCA
	}

	if combined == "" {
		return nil
	}

	existing := &corev1.ConfigMap{}
	if err := r.Get(ctx, client.ObjectKey{Name: combinedCABundleName, Namespace: architectNamespace}, existing); err == nil {
		if existing.Data[clusterCABundleKey] == combined {
			return nil
		}
		existing.Data[clusterCABundleKey] = combined
		logger.Info("Updating combined CA bundle ConfigMap")
		return r.Update(ctx, existing)
	} else if !apierrors.IsNotFound(err) {
		return err
	}

	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      combinedCABundleName,
			Namespace: architectNamespace,
		},
		Data: map[string]string{
			clusterCABundleKey: combined,
		},
	}
	logger.Info("Creating combined CA bundle ConfigMap")
	return r.Create(ctx, cm)
}

func (r *DisconnectedPlatformReconciler) ensureQuayCAInConfigBundle(ctx context.Context, quayRegistry *unstructured.Unstructured) error {
	logger := log.FromContext(ctx)

	caData, err := r.getClusterCABundleData(ctx)
	if err != nil || len(caData) == 0 {
		logger.V(1).Info("Cluster CA bundle not yet available for Quay config bundle")
		return nil
	}

	secretName := quayRegistry.GetName() + "-config-bundle"
	existing := &corev1.Secret{}
	if err := r.Get(ctx, client.ObjectKey{Name: secretName, Namespace: quayRegistry.GetNamespace()}, existing); err == nil {
		if bytes.Equal(existing.Data["extra_ca_cert_cluster-ca.crt"], caData) {
			return nil
		}
		if existing.Data == nil {
			existing.Data = make(map[string][]byte)
		}
		existing.Data["extra_ca_cert_cluster-ca.crt"] = caData
		return r.Update(ctx, existing)
	} else if !apierrors.IsNotFound(err) {
		return err
	}

	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      secretName,
			Namespace: quayRegistry.GetNamespace(),
		},
		Data: map[string][]byte{
			"extra_ca_cert_cluster-ca.crt": caData,
		},
		Type: corev1.SecretTypeOpaque,
	}
	if quayRegistry.GetUID() != "" {
		secret.SetOwnerReferences([]metav1.OwnerReference{
			{
				APIVersion: quayRegistry.GetAPIVersion(),
				Kind:       quayRegistry.GetKind(),
				Name:       quayRegistry.GetName(),
				UID:        quayRegistry.GetUID(),
				Controller: func() *bool { b := true; return &b }(),
			},
		})
	}
	return r.Create(ctx, secret)
}

// addQuayCredentialsIfNeeded adds Quay robot credentials to dockerconfig if managed Quay is deployed
func (r *DisconnectedPlatformReconciler) addQuayCredentialsIfNeeded(ctx context.Context, dockerconfigJSON []byte) ([]byte, bool, error) {
	logger := log.FromContext(ctx)

	// Check if there's a managed Quay instance
	quayRegistry := &unstructured.Unstructured{}
	quayRegistry.SetGroupVersionKind(schema.GroupVersionKind{
		Group:   "quay.redhat.com",
		Version: "v1",
		Kind:    "QuayRegistry",
	})
	quayRegistry.SetName("mirror-operator-quay")
	quayRegistry.SetNamespace(architectNamespace)

	if err := r.Get(ctx, client.ObjectKeyFromObject(quayRegistry), quayRegistry); err != nil {
		// No Quay registry, return unchanged
		return dockerconfigJSON, false, nil
	}

	// Get Quay hostname
	hostname, err := r.getQuayHostname(ctx, quayRegistry)
	if err != nil || hostname == "" {
		// Quay not ready yet
		return dockerconfigJSON, false, nil
	}

	// Parse dockerconfig
	var dockerConfig map[string]interface{}
	if err := json.Unmarshal(dockerconfigJSON, &dockerConfig); err != nil {
		return nil, false, fmt.Errorf("failed to parse dockerconfig: %w", err)
	}

	auths, ok := dockerConfig["auths"].(map[string]interface{})
	if !ok {
		auths = make(map[string]interface{})
		dockerConfig["auths"] = auths
	}

	// Get robot credentials from database
	robot, token, err := r.getQuayRobotCredentials(ctx)
	if err != nil {
		if _, hasQuay := auths[hostname]; hasQuay {
			return dockerconfigJSON, false, nil
		}
		return dockerconfigJSON, false, fmt.Errorf("failed to get Quay robot credentials: %w", err)
	}

	// Add or update Quay credentials (base64 encode username:token)
	authString := base64.StdEncoding.EncodeToString([]byte(robot + ":" + token))
	if existing, hasQuay := auths[hostname]; hasQuay {
		if existingMap, ok := existing.(map[string]interface{}); ok && existingMap["auth"] == authString {
			return dockerconfigJSON, false, nil
		}
	}
	auths[hostname] = map[string]interface{}{
		"auth": authString,
	}

	logger.Info("Updating Quay credentials in pull-secret", "registry", hostname, "robot", robot)

	// Marshal back
	updated, err := json.Marshal(dockerConfig)
	if err != nil {
		return nil, false, fmt.Errorf("failed to marshal updated dockerconfig: %w", err)
	}

	return updated, true, nil
}

// getQuayRobotCredentials retrieves robot account credentials from Quay
// It first checks the cached secret, then queries the Quay database if needed
func (r *DisconnectedPlatformReconciler) getQuayRobotCredentials(ctx context.Context) (string, string, error) {
	logger := log.FromContext(ctx)
	robot := "mirror+mirroroperator"

	// Check if we have cached credentials in a secret
	robotSecret := &corev1.Secret{}
	if err := r.Get(ctx, types.NamespacedName{Name: "quay-robot-credentials", Namespace: architectNamespace}, robotSecret); err == nil {
		token := string(robotSecret.Data["token"])
		if token != "" {
			logger.V(1).Info("Retrieved robot credentials from cached secret")
			return robot, token, nil
		}
	}

	// Secret not found or empty - query Quay database directly
	logger.Info("Cached robot credentials not found, querying Quay database")
	token, err := r.queryQuayRobotToken(ctx, "mirror", "mirroroperator")
	if err != nil {
		return "", "", fmt.Errorf("failed to query robot token from Quay: %w", err)
	}

	// Cache the retrieved token for future use
	if err := r.saveQuayRobotCredentials(ctx, robot, token); err != nil {
		logger.Error(err, "failed to cache robot credentials to secret")
		// Non-fatal - we still have the token
	}

	return robot, token, nil
}

// queryQuayRobotToken queries the Quay database directly for a robot account's token
func (r *DisconnectedPlatformReconciler) queryQuayRobotToken(ctx context.Context, orgName, robotShortName string) (string, error) {
	logger := log.FromContext(ctx)

	// Python script to query robot token from Quay database
	pythonScript := `
import sys
from app import app
from data import model
from data.database import configure

# Initialize database
configure(app.config)

org_name = "` + orgName + `"
robot_short_name = "` + robotShortName + `"
robot_full_name = org_name + "+" + robot_short_name

try:
    # Look up the robot account
    robot = model.user.lookup_robot(robot_full_name)
    if not robot:
        print(f"Robot {robot_full_name} not found", file=sys.stderr)
        sys.exit(1)

    # Retrieve the robot's token
    robot_token = model.user.retrieve_robot_token(robot)
    if not robot_token:
        print(f"Robot {robot_full_name} has no token", file=sys.stderr)
        sys.exit(1)

    print(robot_token)

except Exception as e:
    print(f"Error querying robot token: {e}", file=sys.stderr)
    import traceback
    traceback.print_exc(file=sys.stderr)
    sys.exit(1)
`

	// Execute Python script in Quay pod
	output, err := r.execInQuayPod(ctx, architectNamespace, pythonScript)
	if err != nil {
		return "", fmt.Errorf("failed to execute token query script: %w", err)
	}

	token := strings.TrimSpace(output)
	if token == "" {
		return "", fmt.Errorf("token query script returned empty token")
	}

	logger.Info("Successfully retrieved robot token from Quay database", "org", orgName, "robot", robotShortName)
	return token, nil
}

// mergePullSecrets merges source dockerconfig into existing, preserving Quay credentials
// Returns merged dockerconfig bytes, whether it changed, and any error
func (r *DisconnectedPlatformReconciler) mergePullSecrets(existing, source []byte) ([]byte, bool, error) {
	var existingConfig, sourceConfig map[string]interface{}

	// Parse existing config
	if err := json.Unmarshal(existing, &existingConfig); err != nil {
		return nil, false, fmt.Errorf("failed to parse existing dockerconfig: %w", err)
	}

	// Parse source config
	if err := json.Unmarshal(source, &sourceConfig); err != nil {
		return nil, false, fmt.Errorf("failed to parse source dockerconfig: %w", err)
	}

	existingAuths, _ := existingConfig["auths"].(map[string]interface{})
	sourceAuths, _ := sourceConfig["auths"].(map[string]interface{})

	if existingAuths == nil {
		existingAuths = make(map[string]interface{})
	}
	if sourceAuths == nil {
		sourceAuths = make(map[string]interface{})
	}

	// Preserve Quay credentials from existing
	quayHosts := []string{}
	for host := range existingAuths {
		if strings.Contains(host, "mirror-operator-quay") {
			quayHosts = append(quayHosts, host)
		}
	}

	// Merge: source overwrites existing, except for Quay registries
	changed := false
	for host, auth := range sourceAuths {
		if existingAuth, exists := existingAuths[host]; !exists || fmt.Sprintf("%v", existingAuth) != fmt.Sprintf("%v", auth) {
			existingAuths[host] = auth
			changed = true
		}
	}

	// Quay credentials are already preserved in existingAuths
	// No need to set changed=true since they were never removed

	existingConfig["auths"] = existingAuths

	merged, err := json.Marshal(existingConfig)
	if err != nil {
		return nil, false, fmt.Errorf("failed to marshal merged dockerconfig: %w", err)
	}

	return merged, changed, nil
}

func (r *DisconnectedPlatformReconciler) restartBackendPods(ctx context.Context) error {
	pods := &corev1.PodList{}
	if err := r.List(ctx, pods, client.InNamespace(architectNamespace), client.MatchingLabels{
		"app.kubernetes.io/component": "backend",
		"app.kubernetes.io/part-of":   "mirror-operator",
	}); err != nil {
		return err
	}

	for _, pod := range pods.Items {
		if err := r.Delete(ctx, &pod); err != nil && !apierrors.IsNotFound(err) {
			log.FromContext(ctx).Error(err, "failed to delete backend pod for restart", "pod", pod.Name)
		}
	}
	return nil
}

func architectResourceName(platform *mirrorv1.DisconnectedPlatform, component string) string {
	// Kubernetes resource names must be <= 63 characters
	// Use a shorter prefix and hash long platform names
	prefix := "mo" // mirror-operator shortened
	maxLen := 63

	baseName := prefix + "-" + platform.Name + "-" + component
	if len(baseName) <= maxLen {
		return baseName
	}

	// Name is too long, use hash of platform name
	h := sha256.Sum256([]byte(platform.Name))
	hash := hex.EncodeToString(h[:4]) // 8 character hash
	return prefix + "-" + hash + "-" + component
}

func architectComponentLabels(component string) map[string]string {
	return map[string]string{
		"app.kubernetes.io/name":       "airgap-architect-" + component,
		"app.kubernetes.io/component":  component,
		"app.kubernetes.io/part-of":    "mirror-operator",
		"app.kubernetes.io/managed-by": "mirror-operator",
	}
}

func setOwnerReference(obj *unstructured.Unstructured, owner *mirrorv1.DisconnectedPlatform) {
	obj.SetOwnerReferences([]metav1.OwnerReference{
		{
			APIVersion: owner.APIVersion,
			Kind:       owner.Kind,
			Name:       owner.Name,
			UID:        owner.UID,
			Controller: func() *bool { b := true; return &b }(),
		},
	})
}

func (r *DisconnectedPlatformReconciler) getRouteHostname(route *unstructured.Unstructured) string {
	// First try spec.host (custom hostname)
	if host, found, _ := unstructured.NestedString(route.Object, "spec", "host"); found && host != "" {
		return host
	}

	// Fall back to status.ingress[0].host (auto-generated hostname)
	ingress, found, _ := unstructured.NestedSlice(route.Object, "status", "ingress")
	if found && len(ingress) > 0 {
		if ingressMap, ok := ingress[0].(map[string]interface{}); ok {
			if host, found, _ := unstructured.NestedString(ingressMap, "host"); found && host != "" {
				return host
			}
		}
	}

	return ""
}

func (r *DisconnectedPlatformReconciler) reconcileArchitect(ctx context.Context, platform *mirrorv1.DisconnectedPlatform) error {
	logger := log.FromContext(ctx)
	cfg := platform.Spec.Architect
	if cfg == nil || !cfg.Enabled {
		return r.deleteArchitectResources(ctx, platform)
	}

	isConnected := platform.Spec.Mode == mirrorv1.PlatformModeConnected
	consolePluginEnabled := cfg.ConsolePlugin == nil || cfg.ConsolePlugin.Enabled

	// On connected clusters, only deploy architect resources if console plugin is enabled
	if isConnected && !consolePluginEnabled {
		return r.deleteArchitectResources(ctx, platform)
	}

	replicas := int32(1)
	if cfg.Replicas > 0 {
		replicas = cfg.Replicas
	}

	frontendImage := cfg.FrontendImage
	if frontendImage == "" {
		frontendImage = r.ArchitectFrontendImage
	}
	backendImage := cfg.BackendImage
	if backendImage == "" {
		backendImage = r.ArchitectBackendImage
	}

	// Determine pull secret to use and ensure it exists in operator namespace
	pullSecretName, pullSecretNamespace := getPullSecretReference(cfg)
	if err := r.ensurePullSecret(ctx, pullSecretName, pullSecretNamespace); err != nil {
		return err
	}

	if err := r.ensureClusterCABundle(ctx); err != nil {
		logger.Error(err, "failed to ensure cluster CA bundle ConfigMap")
	}

	// Ensure ServiceAccount and RBAC for backend
	if err := r.ensureArchitectServiceAccount(ctx, platform); err != nil {
		return err
	}

	// Shared proxy secret — must exist before the backend and sidecar deployments
	if err := r.ensureProxySecret(ctx, platform); err != nil {
		return fmt.Errorf("ensuring proxy secret: %w", err)
	}

	// Backend resources
	backendName := architectResourceName(platform, "airgap-architect-backend")
	backendLabels := architectComponentLabels("backend")
	if err := r.ensureArchitectBackend(ctx, platform, backendName, backendImage, replicas, backendLabels, pullSecretName, pullSecretNamespace); err != nil {
		return err
	}
	if err := r.ensureArchitectService(ctx, platform, backendName, int32(architectPort), backendLabels); err != nil {
		return err
	}

	// Routes and standalone frontend are only needed on airgapped clusters
	var frontendRouteHostname, backendRouteHostname string

	if !isConnected {
		// Frontend route
		frontendRouteName := "airgap-architect"
		if err := r.ensureArchitectRoute(ctx, platform, frontendRouteName, cfg.Route, architectResourceName(platform, "airgap-architect-frontend")); err != nil {
			return err
		}
		// Get frontend route hostname for VITE_ALLOWED_HOSTS
		frontendRoute := &unstructured.Unstructured{}
		frontendRoute.SetGroupVersionKind(routeGVK)
		frontendRoute.SetName(frontendRouteName)
		frontendRoute.SetNamespace(architectNamespace)
		if err := r.Get(ctx, client.ObjectKeyFromObject(frontendRoute), frontendRoute); err == nil {
			if cfg.Route != nil && cfg.Route.Host != "" {
				frontendRouteHostname = cfg.Route.Host
			} else {
				frontendRouteHostname = r.getRouteHostname(frontendRoute)
			}
		}

		// Backend API route
		backendRouteName := "airgap-architect-api"
		if err := r.ensureArchitectRoute(ctx, platform, backendRouteName, cfg.Route, architectResourceName(platform, "airgap-architect-backend")); err != nil {
			return err
		}
		// Get backend route hostname for VITE_API_BASE
		backendRoute := &unstructured.Unstructured{}
		backendRoute.SetGroupVersionKind(routeGVK)
		backendRoute.SetName(backendRouteName)
		backendRoute.SetNamespace(architectNamespace)
		if err := r.Get(ctx, client.ObjectKeyFromObject(backendRoute), backendRoute); err == nil {
			if cfg.Route != nil && cfg.Route.Host != "" {
				backendRouteHostname = "api-" + cfg.Route.Host
			} else {
				backendRouteHostname = r.getRouteHostname(backendRoute)
			}
		}
	}

	// Frontend resources (after routes to get hostnames)
	// Skip standalone frontend on connected clusters — the console plugin replaces it
	deployFrontend := !isConnected && frontendImage != "" && (!consolePluginEnabled || cfg.FrontendImage != "")

	if deployFrontend {
		frontendName := architectResourceName(platform, "airgap-architect-frontend")
		frontendLabels := architectComponentLabels("frontend")
		if err := r.ensureArchitectFrontend(ctx, platform, frontendName, frontendImage, replicas, frontendLabels, backendRouteHostname, frontendRouteHostname); err != nil {
			return err
		}
		if err := r.ensureArchitectService(ctx, platform, frontendName, int32(frontendPort), frontendLabels); err != nil {
			return err
		}
		platform.Status.Components = append(platform.Status.Components,
			mirrorv1.ComponentStatus{Name: "airgap-architect-frontend", Status: "Running",
				Kind: "Deployment", APIGroup: "apps", Namespace: architectNamespace},
		)
	} else if consolePluginEnabled && cfg.FrontendImage == "" {
		if err := r.deleteArchitectFrontendResources(ctx, platform); err != nil {
			logger.Error(err, "failed to delete frontend resources")
		}
	}

	// Console Plugin resources (enabled by default, works on both connected and airgapped)
	if consolePluginEnabled {
		consolePluginImage := ""
		if cfg.ConsolePlugin != nil {
			consolePluginImage = cfg.ConsolePlugin.Image
		}
		if consolePluginImage == "" {
			consolePluginImage = r.ArchitectConsolePluginImage
		}
		if consolePluginImage == "" {
			consolePluginImage = envOrDefault("RELATED_IMAGE_ARCHITECT_CONSOLE_PLUGIN",
				"quay.io/mathianasj/openshift-airgap-architect-console-plugin:latest")
		}
		consolePluginBackendImage := r.ArchitectConsolePluginBackendImage
		if consolePluginBackendImage == "" {
			consolePluginBackendImage = envOrDefault("RELATED_IMAGE_ARCHITECT_CONSOLE_PLUGIN_BACKEND",
				"quay.io/mathianasj/openshift-airgap-architect-console-plugin-backend:latest")
		}
		pluginName := "airgap-architect-plugin"
		pluginLabels := architectComponentLabels("console-plugin")
		if err := r.ensureConsolePlugin(ctx, platform, pluginName, consolePluginImage, consolePluginBackendImage, replicas, pluginLabels, pullSecretName, pullSecretNamespace); err != nil {
			return err
		}
		if err := r.ensureArchitectService(ctx, platform, pluginName, int32(9001), pluginLabels); err != nil {
			return err
		}
		if err := r.ensureConsolePluginCR(ctx, platform, pluginName); err != nil {
			return err
		}
		if err := r.enableConsolePluginInOperator(ctx, pluginName); err != nil {
			logger.Error(err, "failed to enable console plugin in operator")
		}
		platform.Status.Components = append(platform.Status.Components,
			mirrorv1.ComponentStatus{Name: "airgap-architect-console-plugin", Status: "Running",
				Kind: "Deployment", APIGroup: "apps", Namespace: architectNamespace},
		)
		logger.Info("Console plugin enabled - UI accessible via OpenShift Console: Administrator → Airgap Architect")
	} else {
		// Delete console plugin resources if disabled or not configured
		if err := r.deleteConsolePluginResources(ctx, platform); err != nil {
			logger.Error(err, "failed to delete console plugin resources")
		}
	}

	// Reflect the actual backend availability rather than assuming Running.
	backendDep := &unstructured.Unstructured{}
	backendDep.SetGroupVersionKind(deploymentGVK)
	backendDep.SetName(backendName)
	backendDep.SetNamespace(architectNamespace)
	backendComponentStatus := "Starting"
	if err := r.Get(ctx, client.ObjectKeyFromObject(backendDep), backendDep); err == nil {
		available, _, _ := unstructured.NestedInt64(backendDep.Object, "status", "availableReplicas")
		if available > 0 {
			backendComponentStatus = "Running"
		}
	}
	platform.Status.Components = append(platform.Status.Components,
		mirrorv1.ComponentStatus{Name: "airgap-architect-backend", Status: backendComponentStatus,
			Kind: "Deployment", APIGroup: "apps", Namespace: architectNamespace},
	)
	return nil
}

// Backend

func (r *DisconnectedPlatformReconciler) ensureArchitectBackend(ctx context.Context, platform *mirrorv1.DisconnectedPlatform, name, image string, replicas int32, labels map[string]string, pullSecretName, pullSecretNamespace string) error {
	dep := &unstructured.Unstructured{}
	dep.SetGroupVersionKind(deploymentGVK)
	dep.SetName(name)
	dep.SetNamespace(architectNamespace)

	// Get GitHub token secret name if configured
	githubTokenSecretName := ""
	if platform.Spec.Architect != nil && platform.Spec.Architect.GitHubTokenSecret != nil {
		githubTokenSecretName = platform.Spec.Architect.GitHubTokenSecret.Name
	}

	deploymentSide := "connected"
	if platform.Spec.Mode == "airgapped" {
		deploymentSide = "disconnected"
	}

	// Get cluster proxy settings
	httpProxy, httpsProxy, noProxy := r.getClusterProxy(ctx)
	proxyEnvs := proxyEnvVarsUnstructured(httpProxy, httpsProxy, noProxy)

	// Build the CORS origin allowlist required by OAA_AUTH_MODE=proxy.
	// All browser traffic arrives via the OpenShift console proxy, so the
	// primary allowed origin is the console URL. Fall back gracefully if the
	// ingress domain is unavailable so the backend still starts.
	allowedOrigins := ""
	if domain, err := r.getClusterIngressDomain(ctx); err == nil {
		allowedOrigins = "https://console-openshift-console." + domain
	}

	// Create container builder with GitHub token secret, deployment side, and proxy env vars
	containerBuilder := makeBackendContainerBuilder(githubTokenSecretName, deploymentSide, proxyEnvs, allowedOrigins)

	if err := r.Get(ctx, client.ObjectKeyFromObject(dep), dep); err == nil {
		return r.updateArchitectDeployment(ctx, platform, name, image, replicas, labels, pullSecretName, pullSecretNamespace, containerBuilder)
	} else if !apierrors.IsNotFound(err) {
		return err
	}
	newDep := architectBackendDeployment(name, image, replicas, labels, pullSecretName, pullSecretNamespace, containerBuilder)
	setOwnerReference(newDep, platform)
	return r.Create(ctx, newDep)
}

func architectBackendDeployment(name, image string, replicas int32, labels map[string]string, pullSecretName, pullSecretNamespace string, buildContainer containerBuilder) *unstructured.Unstructured {
	dep := &unstructured.Unstructured{}
	dep.SetGroupVersionKind(deploymentGVK)
	dep.SetName(name)
	dep.SetNamespace(architectNamespace)
	dep.SetLabels(labels)
	dep.Object["spec"] = architectDeploymentSpec(name, image, replicas, labels, pullSecretName, pullSecretNamespace, buildContainer)
	return dep
}

// makeBackendContainerBuilder creates a container builder function with GitHub token secret support
func makeBackendContainerBuilder(githubTokenSecretName, deploymentSide string, proxyEnvs []map[string]interface{}, allowedOrigins string) containerBuilder {
	return func(name, image string, labels map[string]string) map[string]interface{} {
		env := []interface{}{
			map[string]interface{}{
				"name":  "DATA_DIR",
				"value": "/data",
			},
			map[string]interface{}{
				"name":  "NODE_ENV",
				"value": "production",
			},
			map[string]interface{}{
				"name":  "PULL_SECRET_FILE",
				"value": pullSecretMountPath + "/" + pullSecretKey,
			},
			// REGISTRY_AUTH_FILE is read by authAvailable() in the backend's
			// operator scan logic. Without it the scan returns "Registry auth
			// not configured" even though the pull secret is already mounted.
			map[string]interface{}{
				"name":  "REGISTRY_AUTH_FILE",
				"value": pullSecretMountPath + "/" + pullSecretKey,
			},
			map[string]interface{}{
				"name":  "OPENSHIFT_OPERATOR_MANAGED",
				"value": "true",
			},
			map[string]interface{}{
				"name":  "DEPLOYMENT_SIDE",
				"value": deploymentSide,
			},
			map[string]interface{}{
				"name":  "S3_SECRET_NAME",
				"value": "collection-artifacts",
			},
			map[string]interface{}{
				"name":  "LOG_LEVEL",
				"value": "debug",
			},
			// Bind to 0.0.0.0 so the Kubernetes Service can route to the pod.
			// proxy mode requires the shared secret on every /api request.
			map[string]interface{}{"name": "OAA_AUTH_MODE", "value": "proxy"},
			map[string]interface{}{"name": "OAA_ALLOWED_ORIGINS", "value": allowedOrigins},
			map[string]interface{}{
				"name": "OAA_PROXY_SHARED_SECRET",
				"valueFrom": map[string]interface{}{
					"secretKeyRef": map[string]interface{}{
						"name": architectProxySecret,
						"key":  architectProxySecretKey,
					},
				},
			},
		}

		volumeMounts := []interface{}{
			map[string]interface{}{
				"name":      "data",
				"mountPath": "/data",
			},
			map[string]interface{}{
				"name":      pullSecretVolumeName,
				"mountPath": pullSecretMountPath,
				"readOnly":  true,
			},
			map[string]interface{}{
				"name":      "tls-cert",
				"mountPath": "/var/serving-cert",
				"readOnly":  true,
			},
			map[string]interface{}{
				"name":      clusterCAVolumeName,
				"mountPath": clusterCAMountPath,
				"readOnly":  true,
			},
		}

		env = append(env, map[string]interface{}{
			"name":  "NODE_EXTRA_CA_CERTS",
			"value": clusterCAFilePath,
		})
		env = append(env, map[string]interface{}{
			"name":  "SSL_CERT_FILE",
			"value": clusterCAFilePath,
		})

		// Add TLS environment variables
		env = append(env, map[string]interface{}{
			"name":  "TLS_CERT_PATH",
			"value": "/var/serving-cert/tls.crt",
		})
		env = append(env, map[string]interface{}{
			"name":  "TLS_KEY_PATH",
			"value": "/var/serving-cert/tls.key",
		})

		// Add GitHub token if secret is configured
		if githubTokenSecretName != "" {
			env = append(env, map[string]interface{}{
				"name": "GITHUB_TOKEN",
				"valueFrom": map[string]interface{}{
					"secretKeyRef": map[string]interface{}{
						"name": githubTokenSecretName,
						"key":  "token",
					},
				},
			})
		}

		// Add proxy env vars
		for _, pe := range proxyEnvs {
			env = append(env, pe)
		}

		return map[string]interface{}{
			"name":            "airgap-architect-backend",
			"image":           image,
			"imagePullPolicy": "Always",
			"ports": []interface{}{
				map[string]interface{}{
					"containerPort": int64(architectPort),
					"protocol":      "TCP",
				},
			},
			"env":          env,
			"volumeMounts": volumeMounts,
			// The backend image binds to 127.0.0.1 (loopback only). tcpSocket probes
			// hit the pod IP from the node and always fail against a loopback-only server.
			// exec probes run inside the container's network namespace where localhost works.
			"readinessProbe": map[string]interface{}{
				"exec": map[string]interface{}{
					"command": []interface{}{"node", "-e",
						"require('net').connect(4000,'localhost').on('connect',()=>process.exit(0)).on('error',()=>process.exit(1))"},
				},
				"initialDelaySeconds": int64(5),
				"periodSeconds":       int64(10),
				"failureThreshold":    int64(3),
				"successThreshold":    int64(1),
				"timeoutSeconds":      int64(5),
			},
			"livenessProbe": map[string]interface{}{
				"exec": map[string]interface{}{
					"command": []interface{}{"node", "-e",
						"require('net').connect(4000,'localhost').on('connect',()=>process.exit(0)).on('error',()=>process.exit(1))"},
				},
				"initialDelaySeconds": int64(15),
				"periodSeconds":       int64(20),
				"failureThreshold":    int64(3),
				"successThreshold":    int64(1),
				"timeoutSeconds":      int64(5),
			},
		}
	}
}

func (r *DisconnectedPlatformReconciler) ensureArchitectService(ctx context.Context, platform *mirrorv1.DisconnectedPlatform, name string, port int32, labels map[string]string) error {
	// Check if this is the console plugin or backend service (needs TLS)
	isConsolePlugin := name == "airgap-architect-plugin"
	isBackend := strings.Contains(name, "airgap-architect-backend")
	enableTLS := isConsolePlugin || isBackend

	existing := &unstructured.Unstructured{}
	existing.SetGroupVersionKind(serviceGVK)
	existing.SetName(name)
	existing.SetNamespace(architectNamespace)
	if err := r.Get(ctx, client.ObjectKeyFromObject(existing), existing); err == nil {
		// Update existing service
		svc := architectService(name, port, labels, enableTLS)
		svc.SetResourceVersion(existing.GetResourceVersion())
		setOwnerReference(svc, platform)
		return r.Update(ctx, svc)
	} else if !apierrors.IsNotFound(err) {
		return err
	}
	svc := architectService(name, port, labels, enableTLS)
	setOwnerReference(svc, platform)
	return r.Create(ctx, svc)
}

func architectService(name string, port int32, labels map[string]string, enableTLS bool) *unstructured.Unstructured {
	svc := &unstructured.Unstructured{}
	svc.SetGroupVersionKind(serviceGVK)
	svc.SetName(name)
	svc.SetNamespace(architectNamespace)
	svc.SetLabels(labels)

	// Add serving cert annotation for console plugin to enable HTTPS
	if enableTLS {
		annotations := map[string]interface{}{
			"service.beta.openshift.io/serving-cert-secret-name": name + "-cert",
		}
		svc.SetAnnotations(map[string]string{
			"service.beta.openshift.io/serving-cert-secret-name": name + "-cert",
		})
		unstructured.SetNestedMap(svc.Object, annotations, "metadata", "annotations")
	}

	unstructured.SetNestedField(svc.Object, "ClusterIP", "spec", "type")

	// Port name should be "https" for TLS-enabled services
	portName := "http"
	if enableTLS {
		portName = "https"
	}

	unstructured.SetNestedSlice(svc.Object, []interface{}{
		map[string]interface{}{
			"name":       portName,
			"port":       int64(port),
			"protocol":   "TCP",
			"targetPort": int64(port),
		},
	}, "spec", "ports")
	sel := make(map[string]interface{}, len(labels))
	for k, v := range labels {
		sel[k] = v
	}
	unstructured.SetNestedMap(svc.Object, sel, "spec", "selector")
	return svc
}

// Frontend

func (r *DisconnectedPlatformReconciler) ensureArchitectFrontend(ctx context.Context, platform *mirrorv1.DisconnectedPlatform, name, image string, replicas int32, labels map[string]string, backendRouteHostname, frontendRouteHostname string) error {
	dep := &unstructured.Unstructured{}
	dep.SetGroupVersionKind(deploymentGVK)
	dep.SetName(name)
	dep.SetNamespace(architectNamespace)
	if err := r.Get(ctx, client.ObjectKeyFromObject(dep), dep); err == nil {
		return r.updateArchitectDeployment(ctx, platform, name, image, replicas, labels, "", "", func(name, image string, labels map[string]string) map[string]interface{} {
			return frontendContainer(name, image, labels, backendRouteHostname, frontendRouteHostname)
		})
	} else if !apierrors.IsNotFound(err) {
		return err
	}
	newDep := architectFrontendDeployment(name, image, replicas, labels, backendRouteHostname, frontendRouteHostname)
	setOwnerReference(newDep, platform)
	return r.Create(ctx, newDep)
}

func architectFrontendDeployment(name, image string, replicas int32, labels map[string]string, backendRouteHostname, frontendRouteHostname string) *unstructured.Unstructured {
	dep := &unstructured.Unstructured{}
	dep.SetGroupVersionKind(deploymentGVK)
	dep.SetName(name)
	dep.SetNamespace(architectNamespace)
	dep.SetLabels(labels)
	dep.Object["spec"] = architectDeploymentSpec(name, image, replicas, labels, "", "", func(name, image string, labels map[string]string) map[string]interface{} {
		return frontendContainer(name, image, labels, backendRouteHostname, frontendRouteHostname)
	})
	return dep
}

func frontendContainer(name, image string, labels map[string]string, backendRouteHostname, frontendRouteHostname string) map[string]interface{} {
	apiBase := ""
	if backendRouteHostname != "" {
		apiBase = "https://" + backendRouteHostname
	}
	envVars := []interface{}{
		map[string]interface{}{
			"name":  "NODE_ENV",
			"value": "production",
		},
		map[string]interface{}{
			"name":  "OPENSHIFT_OPERATOR_MANAGED",
			"value": "true",
		},
	}
	if apiBase != "" {
		envVars = append(envVars, map[string]interface{}{
			"name":  "VITE_API_BASE",
			"value": apiBase,
		})
	}
	if frontendRouteHostname != "" {
		envVars = append(envVars, map[string]interface{}{
			"name":  "VITE_ALLOWED_HOSTS",
			"value": frontendRouteHostname,
		})
	}
	envVars = append(envVars, map[string]interface{}{
		"name":  "NODE_EXTRA_CA_CERTS",
		"value": clusterCAFilePath,
	})
	return map[string]interface{}{
		"name":  "airgap-architect-frontend",
		"image": image,
		"ports": []interface{}{
			map[string]interface{}{
				"containerPort": int64(frontendPort),
				"protocol":      "TCP",
			},
		},
		"env": envVars,
		"volumeMounts": []interface{}{
			map[string]interface{}{
				"name":      clusterCAVolumeName,
				"mountPath": clusterCAMountPath,
				"readOnly":  true,
			},
		},
		"readinessProbe": map[string]interface{}{
			"tcpSocket": map[string]interface{}{
				"port": int64(frontendPort),
			},
			"initialDelaySeconds": int64(5),
			"periodSeconds":       int64(10),
			"failureThreshold":    int64(3),
			"successThreshold":    int64(1),
			"timeoutSeconds":      int64(1),
		},
		"livenessProbe": map[string]interface{}{
			"tcpSocket": map[string]interface{}{
				"port": int64(frontendPort),
			},
			"initialDelaySeconds": int64(15),
			"periodSeconds":       int64(20),
			"failureThreshold":    int64(3),
			"successThreshold":    int64(1),
			"timeoutSeconds":      int64(1),
		},
	}
}

// Console Plugin

func (r *DisconnectedPlatformReconciler) ensureConsolePlugin(ctx context.Context, platform *mirrorv1.DisconnectedPlatform, name, image, backendImage string, replicas int32, labels map[string]string, pullSecretName, pullSecretNamespace string) error {
	dep := &unstructured.Unstructured{}
	dep.SetGroupVersionKind(deploymentGVK)
	dep.SetName(name)
	dep.SetNamespace(architectNamespace)
	if err := r.Get(ctx, client.ObjectKeyFromObject(dep), dep); err == nil {
		// Build the desired spec with the nginx container then inject the sidecar,
		// mirroring what consolePluginDeployment does on the create path.
		return r.updateConsolePluginDeployment(ctx, platform, name, image, backendImage, replicas, labels, pullSecretName, pullSecretNamespace)
	} else if !apierrors.IsNotFound(err) {
		return err
	}
	newDep := consolePluginDeployment(name, image, backendImage, architectResourceName(platform, "airgap-architect-backend"), replicas, labels, pullSecretName, pullSecretNamespace)
	setOwnerReference(newDep, platform)
	return r.Create(ctx, newDep)
}

// updateConsolePluginDeployment updates the console plugin Deployment ensuring
// both the nginx container and the Express backend sidecar are present.
func (r *DisconnectedPlatformReconciler) updateConsolePluginDeployment(ctx context.Context, platform *mirrorv1.DisconnectedPlatform, name, image, backendImage string, replicas int32, labels map[string]string, pullSecretName, pullSecretNamespace string) error {
	logger := log.FromContext(ctx)
	existing := &unstructured.Unstructured{}
	existing.SetGroupVersionKind(deploymentGVK)
	existing.SetName(name)
	existing.SetNamespace(architectNamespace)
	if err := r.Get(ctx, client.ObjectKeyFromObject(existing), existing); err != nil {
		return err
	}

	// Build desired spec with nginx container.
	desiredSpec := architectDeploymentSpec(name, image, replicas, labels, pullSecretName, pullSecretNamespace, func(n, i string, l map[string]string) map[string]interface{} {
		return consolePluginContainer(n, i, backendImage, l)
	})

	// Inject the Express backend sidecar alongside the nginx container.
	if containers, ok, _ := unstructured.NestedSlice(desiredSpec, "template", "spec", "containers"); ok {
		hasSidecar := false
		for _, c := range containers {
			cm, _ := c.(map[string]interface{})
			if cm["name"] == "plugin-backend" {
				hasSidecar = true
				break
			}
		}
		if !hasSidecar {
			containers = append(containers, consolePluginBackendSidecar(backendImage, architectResourceName(platform, "airgap-architect-backend")))
		} else {
			// Update existing sidecar image if it changed.
			for i, c := range containers {
				cm, _ := c.(map[string]interface{})
				if cm["name"] == "plugin-backend" {
					cm["image"] = backendImage
					containers[i] = cm
					break
				}
			}
		}
		_ = unstructured.SetNestedSlice(desiredSpec, containers, "template", "spec", "containers")
	}

	existingSpec, _, _ := unstructured.NestedMap(existing.Object, "spec")
	equal, reason := deploymentsEqual(existingSpec, desiredSpec)
	if equal {
		logger.V(1).Info("Console plugin deployment spec unchanged, skipping update", "name", name)
		return nil
	}
	logger.Info("Updating console plugin deployment", "name", name, "reason", reason)

	dep := &unstructured.Unstructured{}
	dep.SetGroupVersionKind(deploymentGVK)
	dep.SetName(name)
	dep.SetNamespace(architectNamespace)
	dep.SetLabels(labels)
	dep.SetResourceVersion(existing.GetResourceVersion())
	setOwnerReference(dep, platform)
	dep.Object["spec"] = desiredSpec
	return r.Update(ctx, dep)
}

func consolePluginDeployment(name, image, backendImage, architectBackendSvcName string, replicas int32, labels map[string]string, pullSecretName, pullSecretNamespace string) *unstructured.Unstructured {
	dep := &unstructured.Unstructured{}
	dep.SetGroupVersionKind(deploymentGVK)
	dep.SetName(name)
	dep.SetNamespace(architectNamespace)
	dep.SetLabels(labels)
	dep.Object["spec"] = architectDeploymentSpec(name, image, replicas, labels, pullSecretName, pullSecretNamespace, func(name, image string, labels map[string]string) map[string]interface{} {
		return consolePluginContainer(name, image, backendImage, labels)
	})
	// Inject the Express backend sidecar into the pod's containers list.
	if containers, ok, _ := unstructured.NestedSlice(dep.Object, "spec", "template", "spec", "containers"); ok {
		containers = append(containers, consolePluginBackendSidecar(backendImage, architectBackendSvcName))
		_ = unstructured.SetNestedSlice(dep.Object, containers, "spec", "template", "spec", "containers")
	}
	return dep
}

// consolePluginContainer returns the FIRST container (nginx) for the console
// plugin pod. The architectDeploymentSpec wraps it in containers:[...].
// The sidecar Express backend is injected by patching the pod spec after
// architectDeploymentSpec returns — see consolePluginDeployment.
//
// NOTE: backendImage is accepted here so callers that use the containerBuilder
// callback (updateArchitectDeployment) can patch the existing containers list
// with the sidecar via consolePluginDeployment's post-process step.
func consolePluginContainer(name, image, backendImage string, labels map[string]string) map[string]interface{} {
	return map[string]interface{}{
		"name":            "plugin",
		"image":           image,
		"imagePullPolicy": "Always",
		"ports": []interface{}{
			map[string]interface{}{
				"containerPort": int64(9001),
				"name":          "https",
				"protocol":      "TCP",
			},
		},
		"volumeMounts": []interface{}{
			map[string]interface{}{
				"name":      "serving-cert",
				"mountPath": "/var/serving-cert",
				"readOnly":  true,
			},
		},
		"resources": map[string]interface{}{
			"requests": map[string]interface{}{
				"cpu":    "100m",
				"memory": "128Mi",
			},
			"limits": map[string]interface{}{
				"cpu":    "500m",
				"memory": "256Mi",
			},
		},
		"livenessProbe": map[string]interface{}{
			"httpGet": map[string]interface{}{
				"path":   "/plugin-manifest.json",
				"port":   int64(9001),
				"scheme": "HTTPS",
			},
			"initialDelaySeconds": int64(5),
			"periodSeconds":       int64(10),
			"failureThreshold":    int64(3),
			"successThreshold":    int64(1),
			"timeoutSeconds":      int64(1),
		},
		"readinessProbe": map[string]interface{}{
			"httpGet": map[string]interface{}{
				"path":   "/plugin-manifest.json",
				"port":   int64(9001),
				"scheme": "HTTPS",
			},
			"initialDelaySeconds": int64(5),
			"periodSeconds":       int64(10),
			"failureThreshold":    int64(3),
			"successThreshold":    int64(1),
			"timeoutSeconds":      int64(1),
		},
	}
}

// consolePluginBackendSidecar returns the Express API sidecar container that
// handles /api/* routes proxied from the nginx container on 127.0.0.1:4001.
// architectBackendSvcName is the in-cluster Service name of the architect
// backend (e.g. "mo-disconnected-platform-airgap-architect-backend").
func consolePluginBackendSidecar(image, architectBackendSvcName string) map[string]interface{} {
	oaaBackendURL := fmt.Sprintf("http://%s:%d", architectBackendSvcName, architectPort)
	return map[string]interface{}{
		"name":            "plugin-backend",
		"image":           image,
		"imagePullPolicy": "Always",
		"ports": []interface{}{
			map[string]interface{}{
				"containerPort": int64(4001),
				"name":          "api",
				"protocol":      "TCP",
			},
		},
		"env": []interface{}{
			map[string]interface{}{"name": "PORT", "value": "4001"},
			map[string]interface{}{"name": "NODE_ENV", "value": "production"},
			map[string]interface{}{"name": "OAA_BACKEND_URL", "value": oaaBackendURL},
			map[string]interface{}{"name": "OPENSHIFT_OPERATOR_MANAGED", "value": "true"},
			// Shared secret to authenticate sidecar → backend proxy calls (OAA_AUTH_MODE=proxy)
			map[string]interface{}{
				"name": "OAA_PROXY_SHARED_SECRET",
				"valueFrom": map[string]interface{}{
					"secretKeyRef": map[string]interface{}{
						"name": architectProxySecret,
						"key":  architectProxySecretKey,
					},
				},
			},
		},
		"resources": map[string]interface{}{
			"requests": map[string]interface{}{
				"cpu":    "50m",
				"memory": "128Mi",
			},
			"limits": map[string]interface{}{
				"cpu":    "200m",
				"memory": "512Mi",
			},
		},
		"livenessProbe": map[string]interface{}{
			"httpGet": map[string]interface{}{
				"path": "/api/health",
				"port": int64(4001),
			},
			"initialDelaySeconds": int64(10),
			"periodSeconds":       int64(15),
			"failureThreshold":    int64(3),
		},
		"readinessProbe": map[string]interface{}{
			"httpGet": map[string]interface{}{
				"path": "/api/health",
				"port": int64(4001),
			},
			"initialDelaySeconds": int64(5),
			"periodSeconds":       int64(10),
			"failureThreshold":    int64(3),
		},
	}
}

func (r *DisconnectedPlatformReconciler) ensureConsolePluginCR(ctx context.Context, platform *mirrorv1.DisconnectedPlatform, pluginName string) error {
	logger := log.FromContext(ctx)

	consolePlugin := &unstructured.Unstructured{}
	consolePlugin.SetGroupVersionKind(schema.GroupVersionKind{
		Group:   "console.openshift.io",
		Version: "v1",
		Kind:    "ConsolePlugin",
	})
	consolePlugin.SetName(pluginName)

	if err := r.Get(ctx, client.ObjectKeyFromObject(consolePlugin), consolePlugin); err == nil {
		// Already exists, verify spec
		return r.updateConsolePluginCR(ctx, platform, consolePlugin, pluginName)
	} else if !apierrors.IsNotFound(err) {
		return err
	}

	// Create new ConsolePlugin CR
	consolePlugin.Object["spec"] = map[string]interface{}{
		"displayName": "Airgap Architect",
		"backend": map[string]interface{}{
			"type": "Service",
			"service": map[string]interface{}{
				"name":      pluginName,
				"namespace": architectNamespace,
				"port":      int64(9001),
				"basePath":  "/",
			},
		},
		// Route the console's /backend/* alias through the plugin's own nginx so
		// it reaches the sidecar (which adds x-oaa-proxy-auth + x-forwarded-user)
		// rather than hitting the backend service directly (which rejects unauthenticated calls).
		"proxy": []interface{}{
			map[string]interface{}{
				"alias":         "backend",
				"authorization": "None",
				"endpoint": map[string]interface{}{
					"type": "Service",
					"service": map[string]interface{}{
						"name":      pluginName,
						"namespace": architectNamespace,
						"port":      int64(9001),
					},
				},
			},
		},
	}

	logger.Info("Creating ConsolePlugin CR", "name", pluginName)
	return r.Create(ctx, consolePlugin)
}

func (r *DisconnectedPlatformReconciler) updateConsolePluginCR(ctx context.Context, platform *mirrorv1.DisconnectedPlatform, consolePlugin *unstructured.Unstructured, pluginName string) error {
	logger := log.FromContext(ctx)

	logger.Info("Updating ConsolePlugin CR - fetching service-ca certificate", "pluginName", pluginName)

	// Get the service-ca certificate
	caCertContent, err := r.getServiceCACert(ctx)
	if err != nil {
		logger.Error(err, "failed to get service-ca certificate, plugin may not load properly")
		caCertContent = "" // Continue without cert - will use insecure connection
	} else {
		logger.Info("Successfully retrieved service-ca certificate", "certLength", len(caCertContent))
	}

	desiredSpec := map[string]interface{}{
		"displayName": "Airgap Architect",
		"backend": map[string]interface{}{
			"type": "Service",
			"service": map[string]interface{}{
				"name":      pluginName,
				"namespace": architectNamespace,
				"port":      int64(9001),
				"basePath":  "/",
			},
		},
		// Route the console's /backend/* alias through the plugin's own nginx so
		// it reaches the sidecar (which adds x-oaa-proxy-auth + x-forwarded-user)
		// rather than hitting the backend service directly (which rejects unauthenticated calls).
		"proxy": []interface{}{
			map[string]interface{}{
				"alias":         "backend",
				"authorization": "None",
				"endpoint": map[string]interface{}{
					"type": "Service",
					"service": map[string]interface{}{
						"name":      pluginName,
						"namespace": architectNamespace,
						"port":      int64(9001),
					},
				},
			},
		},
	}

	// Add caCertificate if we have one
	if caCertContent != "" {
		backendMap := desiredSpec["backend"].(map[string]interface{})
		serviceMap := backendMap["service"].(map[string]interface{})
		serviceMap["caCertificate"] = caCertContent
		logger.Info("Adding CA certificate to ConsolePlugin spec", "certLength", len(caCertContent))
	}

	currentSpec, _, _ := unstructured.NestedMap(consolePlugin.Object, "spec")

	// Check if caCertificate field changed
	currentCert, _, _ := unstructured.NestedString(consolePlugin.Object, "spec", "backend", "service", "caCertificate")
	needsUpdate := currentCert != caCertContent

	if !needsUpdate && fmt.Sprintf("%v", currentSpec) == fmt.Sprintf("%v", desiredSpec) {
		return nil
	}

	consolePlugin.Object["spec"] = desiredSpec
	logger.Info("Updating ConsolePlugin CR", "name", pluginName, "reason", "adding CA certificate")
	return r.Update(ctx, consolePlugin)
}

// enableConsolePluginInOperator patches the console operator to enable a plugin
func (r *DisconnectedPlatformReconciler) enableConsolePluginInOperator(ctx context.Context, pluginName string) error {
	logger := log.FromContext(ctx)

	console := &unstructured.Unstructured{}
	console.SetGroupVersionKind(schema.GroupVersionKind{
		Group:   "operator.openshift.io",
		Version: "v1",
		Kind:    "Console",
	})
	console.SetName("cluster")

	if err := r.Get(ctx, client.ObjectKeyFromObject(console), console); err != nil {
		return fmt.Errorf("failed to get console operator: %w", err)
	}

	// Get current plugins list
	plugins, found, err := unstructured.NestedStringSlice(console.Object, "spec", "plugins")
	if err != nil {
		return fmt.Errorf("failed to get plugins list: %w", err)
	}
	if !found {
		plugins = []string{}
	}

	// Check if plugin is already enabled
	for _, p := range plugins {
		if p == pluginName {
			logger.V(1).Info("Console plugin already enabled", "plugin", pluginName)
			return nil
		}
	}

	// Add plugin to list
	plugins = append(plugins, pluginName)
	if err := unstructured.SetNestedStringSlice(console.Object, plugins, "spec", "plugins"); err != nil {
		return fmt.Errorf("failed to set plugins list: %w", err)
	}

	logger.Info("Enabling console plugin in operator", "plugin", pluginName)
	return r.Update(ctx, console)
}

// getServiceCACert retrieves the service-ca certificate bundle
func (r *DisconnectedPlatformReconciler) getServiceCACert(ctx context.Context) (string, error) {
	// The service-ca-operator maintains a signing CA bundle
	configMap := &corev1.ConfigMap{}
	err := r.Get(ctx, types.NamespacedName{
		Name:      "signing-cabundle",
		Namespace: "openshift-service-ca",
	}, configMap)

	if err != nil {
		return "", fmt.Errorf("failed to get signing-cabundle ConfigMap: %w", err)
	}

	caCert, ok := configMap.Data["ca-bundle.crt"]
	if !ok {
		return "", fmt.Errorf("ca-bundle.crt not found in ConfigMap")
	}

	return caCert, nil
}

func (r *DisconnectedPlatformReconciler) deleteConsolePluginResources(ctx context.Context, platform *mirrorv1.DisconnectedPlatform) error {
	logger := log.FromContext(ctx)
	pluginName := "airgap-architect-plugin"

	// Delete ConsolePlugin CR
	consolePlugin := &unstructured.Unstructured{}
	consolePlugin.SetGroupVersionKind(schema.GroupVersionKind{
		Group:   "console.openshift.io",
		Version: "v1",
		Kind:    "ConsolePlugin",
	})
	consolePlugin.SetName(pluginName)
	if err := r.Delete(ctx, consolePlugin); err != nil && !apierrors.IsNotFound(err) {
		logger.Error(err, "failed to delete ConsolePlugin CR")
	}

	// Delete Service
	svc := &unstructured.Unstructured{}
	svc.SetGroupVersionKind(serviceGVK)
	svc.SetName(pluginName)
	svc.SetNamespace(architectNamespace)
	if err := r.Delete(ctx, svc); err != nil && !apierrors.IsNotFound(err) {
		logger.Error(err, "failed to delete console plugin service")
	}

	// Delete Deployment
	dep := &unstructured.Unstructured{}
	dep.SetGroupVersionKind(deploymentGVK)
	dep.SetName(pluginName)
	dep.SetNamespace(architectNamespace)
	if err := r.Delete(ctx, dep); err != nil && !apierrors.IsNotFound(err) {
		logger.Error(err, "failed to delete console plugin deployment")
	}

	return nil
}

func (r *DisconnectedPlatformReconciler) deleteArchitectFrontendResources(ctx context.Context, platform *mirrorv1.DisconnectedPlatform) error {
	logger := log.FromContext(ctx)
	frontendName := architectResourceName(platform, "airgap-architect-frontend")

	// Delete Service
	svc := &unstructured.Unstructured{}
	svc.SetGroupVersionKind(serviceGVK)
	svc.SetName(frontendName)
	svc.SetNamespace(architectNamespace)
	if err := r.Delete(ctx, svc); err != nil && !apierrors.IsNotFound(err) {
		logger.Error(err, "failed to delete frontend service")
	}

	// Delete Deployment
	dep := &unstructured.Unstructured{}
	dep.SetGroupVersionKind(deploymentGVK)
	dep.SetName(frontendName)
	dep.SetNamespace(architectNamespace)
	if err := r.Delete(ctx, dep); err != nil && !apierrors.IsNotFound(err) {
		logger.Error(err, "failed to delete frontend deployment")
	}

	// Delete Route
	route := &unstructured.Unstructured{}
	route.SetGroupVersionKind(routeGVK)
	route.SetName("airgap-architect")
	route.SetNamespace(architectNamespace)
	if err := r.Delete(ctx, route); err != nil && !apierrors.IsNotFound(err) {
		logger.Error(err, "failed to delete frontend route")
	}

	return nil
}

// Shared deployment helpers

type containerBuilder func(name, image string, labels map[string]string) map[string]interface{}

func architectDeploymentSpec(name, image string, replicas int32, labels map[string]string, pullSecretName, pullSecretNamespace string, buildContainer containerBuilder) map[string]interface{} {
	component := labels["app.kubernetes.io/component"]
	templateLabels := map[string]interface{}{}
	for k, v := range labels {
		templateLabels[k] = v
	}

	volumes := []interface{}{
		map[string]interface{}{
			"name":     "data",
			"emptyDir": map[string]interface{}{},
		},
	}

	// Add pull secret volume only for backend component
	if component == "backend" && pullSecretName != "" {
		volumes = append(volumes, map[string]interface{}{
			"name": pullSecretVolumeName,
			"secret": map[string]interface{}{
				"secretName": pullSecretName,
			},
		})
	}

	// Add TLS cert volume for backend component
	if component == "backend" {
		volumes = append(volumes, map[string]interface{}{
			"name": "tls-cert",
			"secret": map[string]interface{}{
				"secretName": name + "-cert",
			},
		})
	}

	// Add serving cert volume for console plugin component
	if component == "console-plugin" {
		volumes = append(volumes, map[string]interface{}{
			"name": "serving-cert",
			"secret": map[string]interface{}{
				"secretName": "airgap-architect-plugin-cert",
			},
		})
	}

	// Add cluster CA bundle volume for backend and frontend
	if component == "backend" || component == "frontend" {
		volumes = append(volumes, map[string]interface{}{
			"name": clusterCAVolumeName,
			"configMap": map[string]interface{}{
				"name":     clusterCABundleName,
				"optional": true,
			},
		})
	}

	podSpec := map[string]interface{}{
		"containers": []interface{}{
			buildContainer(name, image, labels),
		},
		"volumes": volumes,
	}

	// Add ServiceAccount for backend and console-plugin components.
	// The console-plugin pod's sidecar makes direct Kubernetes API calls
	// (e.g. GET collectionpipelines) so it needs the same RBAC as the backend.
	if component == "backend" || component == "console-plugin" {
		podSpec["serviceAccountName"] = "airgap-architect-backend"
	}

	return map[string]interface{}{
		"replicas": int64(replicas),
		"selector": map[string]interface{}{
			"matchLabels": map[string]interface{}{
				"app.kubernetes.io/name":      "airgap-architect-" + component,
				"app.kubernetes.io/component": component,
			},
		},
		"template": map[string]interface{}{
			"metadata": map[string]interface{}{
				"labels": templateLabels,
			},
			"spec": podSpec,
		},
	}
}

func (r *DisconnectedPlatformReconciler) updateArchitectDeployment(ctx context.Context, platform *mirrorv1.DisconnectedPlatform, name, image string, replicas int32, labels map[string]string, pullSecretName, pullSecretNamespace string, buildContainer containerBuilder) error {
	logger := log.FromContext(ctx)
	existing := &unstructured.Unstructured{}
	existing.SetGroupVersionKind(deploymentGVK)
	existing.SetName(name)
	existing.SetNamespace(architectNamespace)
	if err := r.Get(ctx, client.ObjectKeyFromObject(existing), existing); err != nil {
		return err
	}

	// Build desired spec
	desiredSpec := architectDeploymentSpec(name, image, replicas, labels, pullSecretName, pullSecretNamespace, buildContainer)

	// Compare with existing spec to avoid unnecessary updates
	existingSpec, found, err := unstructured.NestedMap(existing.Object, "spec")
	if err != nil {
		return fmt.Errorf("failed to get existing spec: %w", err)
	}
	if found {
		// Compare critical fields that would require an update
		equal, reason := deploymentsEqual(existingSpec, desiredSpec)
		if equal {
			logger.V(1).Info("Deployment spec unchanged, skipping update", "name", name)
			return nil
		}
		logger.Info("Deployment specs differ, will update", "name", name, "reason", reason)
	}

	// Specs differ, perform update
	dep := &unstructured.Unstructured{}
	dep.SetGroupVersionKind(deploymentGVK)
	dep.SetName(name)
	dep.SetNamespace(architectNamespace)
	dep.SetLabels(labels)
	dep.SetResourceVersion(existing.GetResourceVersion())
	setOwnerReference(dep, platform)
	dep.Object["spec"] = desiredSpec

	logger.Info("Updating deployment due to spec changes", "name", name)
	return r.Update(ctx, dep)
}

// deploymentsEqual compares deployment specs, ignoring fields that don't affect pod template
func deploymentsEqual(existing, desired map[string]interface{}) (bool, string) {
	// Compare replicas
	existingReplicas, _, _ := unstructured.NestedInt64(existing, "replicas")
	desiredReplicas, _, _ := unstructured.NestedInt64(desired, "replicas")
	if existingReplicas != desiredReplicas {
		return false, "replicas differ"
	}

	// Get container specs for comparison (most important for changes)
	existingContainers, _, _ := unstructured.NestedSlice(existing, "template", "spec", "containers")
	desiredContainers, _, _ := unstructured.NestedSlice(desired, "template", "spec", "containers")

	if len(existingContainers) != len(desiredContainers) {
		return false, "container count differs"
	}

	// Compare first container (we only have one)
	if len(existingContainers) > 0 && len(desiredContainers) > 0 {
		existingContainer, _ := existingContainers[0].(map[string]interface{})
		desiredContainer, _ := desiredContainers[0].(map[string]interface{})

		// Compare critical fields: image, env, volumeMounts
		if existingContainer["image"] != desiredContainer["image"] {
			return false, fmt.Sprintf("image differs: existing=%s desired=%s", existingContainer["image"], desiredContainer["image"])
		}

		// Compare env vars
		existingEnv, _ := json.Marshal(existingContainer["env"])
		desiredEnv, _ := json.Marshal(desiredContainer["env"])
		if string(existingEnv) != string(desiredEnv) {
			return false, "env differs"
		}

		// Compare volume mounts
		existingMounts, _ := json.Marshal(existingContainer["volumeMounts"])
		desiredMounts, _ := json.Marshal(desiredContainer["volumeMounts"])
		if string(existingMounts) != string(desiredMounts) {
			return false, "volumeMounts differ"
		}

		// Compare readiness probe
		existingReadiness, _ := json.Marshal(existingContainer["readinessProbe"])
		desiredReadiness, _ := json.Marshal(desiredContainer["readinessProbe"])
		if string(existingReadiness) != string(desiredReadiness) {
			return false, fmt.Sprintf("readinessProbe differs: existing=%s desired=%s", string(existingReadiness), string(desiredReadiness))
		}

		// Compare liveness probe
		existingLiveness, _ := json.Marshal(existingContainer["livenessProbe"])
		desiredLiveness, _ := json.Marshal(desiredContainer["livenessProbe"])
		if string(existingLiveness) != string(desiredLiveness) {
			return false, fmt.Sprintf("livenessProbe differs: existing=%s desired=%s", string(existingLiveness), string(desiredLiveness))
		}
	}

	// Specs are equivalent
	return true, ""
}

// Route

func (r *DisconnectedPlatformReconciler) ensureArchitectRoute(ctx context.Context, platform *mirrorv1.DisconnectedPlatform, routeName string, routeCfg *mirrorv1.RouteConfig, frontendServiceName string) error {
	route := &unstructured.Unstructured{}
	route.SetGroupVersionKind(routeGVK)
	route.SetName(routeName)
	route.SetNamespace(architectNamespace)
	if err := r.Get(ctx, client.ObjectKeyFromObject(route), route); err == nil {
		return r.updateArchitectRoute(ctx, platform, routeName, routeCfg, frontendServiceName)
	} else if !apierrors.IsNotFound(err) {
		return err
	}
	newRoute := architectRoute(routeName, routeCfg, frontendServiceName)
	setOwnerReference(newRoute, platform)
	return r.Create(ctx, newRoute)
}

func (r *DisconnectedPlatformReconciler) updateArchitectRoute(ctx context.Context, platform *mirrorv1.DisconnectedPlatform, routeName string, routeCfg *mirrorv1.RouteConfig, frontendServiceName string) error {
	route := architectRoute(routeName, routeCfg, frontendServiceName)
	existing := &unstructured.Unstructured{}
	existing.SetGroupVersionKind(routeGVK)
	existing.SetName(routeName)
	existing.SetNamespace(architectNamespace)
	if err := r.Get(ctx, client.ObjectKeyFromObject(existing), existing); err != nil {
		return err
	}
	route.SetResourceVersion(existing.GetResourceVersion())
	setOwnerReference(route, platform)
	return r.Update(ctx, route)
}

func architectRoute(routeName string, routeCfg *mirrorv1.RouteConfig, frontendServiceName string) *unstructured.Unstructured {
	route := &unstructured.Unstructured{}
	route.SetGroupVersionKind(routeGVK)
	route.SetName(routeName)
	route.SetNamespace(architectNamespace)
	route.SetLabels(map[string]string{
		"app.kubernetes.io/name":       "airgap-architect",
		"app.kubernetes.io/part-of":    "mirror-operator",
		"app.kubernetes.io/managed-by": "mirror-operator",
	})
	unstructured.SetNestedField(route.Object, "Service", "spec", "to", "kind")
	unstructured.SetNestedField(route.Object, frontendServiceName, "spec", "to", "name")
	unstructured.SetNestedField(route.Object, "http", "spec", "port", "targetPort")

	// Handle custom host if specified
	if routeCfg != nil && routeCfg.Host != "" {
		unstructured.SetNestedField(route.Object, routeCfg.Host, "spec", "host")
	}

	// Set TLS termination (default to edge if not specified)
	termination := "edge"
	if routeCfg != nil && routeCfg.TLS != nil && routeCfg.TLS.Termination != "" {
		termination = routeCfg.TLS.Termination
	}
	unstructured.SetNestedField(route.Object, termination, "spec", "tls", "termination")
	unstructured.SetNestedField(route.Object, "Redirect", "spec", "tls", "insecureEdgeTerminationPolicy")

	return route
}

// Cleanup

func (r *DisconnectedPlatformReconciler) deleteArchitectResources(ctx context.Context, platform *mirrorv1.DisconnectedPlatform) error {
	backendName := architectResourceName(platform, "airgap-architect-backend")
	frontendName := architectResourceName(platform, "airgap-architect-frontend")

	_ = r.deleteResource(ctx, deploymentGVK, backendName)
	_ = r.deleteResource(ctx, deploymentGVK, frontendName)
	_ = r.deleteResource(ctx, serviceGVK, backendName)
	_ = r.deleteResource(ctx, serviceGVK, frontendName)
	_ = r.deleteResource(ctx, routeGVK, "airgap-architect")
	_ = r.deleteResource(ctx, routeGVK, "airgap-architect-api")
	if err := r.deleteConsolePluginResources(ctx, platform); err != nil {
		log.FromContext(ctx).Error(err, "failed to delete console plugin resources")
	}
	return nil
}

func (r *DisconnectedPlatformReconciler) deleteResource(ctx context.Context, gvk schema.GroupVersionKind, name string) error {
	obj := &unstructured.Unstructured{}
	obj.SetGroupVersionKind(gvk)
	obj.SetName(name)
	obj.SetNamespace(architectNamespace)
	if err := r.Get(ctx, client.ObjectKeyFromObject(obj), obj); err != nil {
		if apierrors.IsNotFound(err) {
			return nil
		}
		return err
	}
	return r.Delete(ctx, obj)
}

// secretEventHandler watches for changes to the OpenShift pull secret and triggers reconciliation
type secretEventHandler struct {
	client client.Client
}

func (h *secretEventHandler) Create(ctx context.Context, e event.TypedCreateEvent[client.Object], q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
	// No action needed on create
}

func (h *secretEventHandler) Update(ctx context.Context, e event.TypedUpdateEvent[client.Object], q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
	h.handleSecret(ctx, e.ObjectNew, q)
}

func (h *secretEventHandler) Delete(ctx context.Context, e event.TypedDeleteEvent[client.Object], q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
	// No action needed on delete
}

func (h *secretEventHandler) Generic(ctx context.Context, e event.TypedGenericEvent[client.Object], q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
	// No action needed
}

func (h *secretEventHandler) handleSecret(ctx context.Context, obj client.Object, q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
	secret, ok := obj.(*corev1.Secret)
	if !ok {
		return
	}

	// Only watch the OpenShift pull secret
	if secret.Namespace != defaultPullSecretNS || secret.Name != defaultPullSecretName {
		return
	}

	// Trigger reconciliation for all DisconnectedPlatform resources
	platformList := &mirrorv1.DisconnectedPlatformList{}
	if err := h.client.List(ctx, platformList); err != nil {
		return
	}

	for _, platform := range platformList.Items {
		q.Add(reconcile.Request{
			NamespacedName: types.NamespacedName{
				Name:      platform.Name,
				Namespace: platform.Namespace,
			},
		})
	}
}

// collectionPipelineEventHandler triggers DisconnectedPlatform reconciliation when CollectionPipelines complete
type collectionPipelineEventHandler struct {
	client client.Client
}

func (h *collectionPipelineEventHandler) Create(ctx context.Context, e event.TypedCreateEvent[client.Object], q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
	// Trigger on create to set up initial file server
	h.triggerPlatformReconcile(ctx, q)
}

func (h *collectionPipelineEventHandler) Update(ctx context.Context, e event.TypedUpdateEvent[client.Object], q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
	oldPipeline, oldOk := e.ObjectOld.(*mirrorv1.CollectionPipeline)
	newPipeline, newOk := e.ObjectNew.(*mirrorv1.CollectionPipeline)

	if !oldOk || !newOk {
		return
	}

	// Only trigger if phase changed to Complete or Succeeded
	if (newPipeline.Status.Phase == "Complete" || newPipeline.Status.Phase == "Succeeded") &&
		oldPipeline.Status.Phase != newPipeline.Status.Phase {
		h.triggerPlatformReconcile(ctx, q)
	}
}

func (h *collectionPipelineEventHandler) Delete(ctx context.Context, e event.TypedDeleteEvent[client.Object], q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
	// Trigger on delete to remove from file server
	h.triggerPlatformReconcile(ctx, q)
}

func (h *collectionPipelineEventHandler) Generic(ctx context.Context, e event.TypedGenericEvent[client.Object], q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
	// Not needed
}

func (h *collectionPipelineEventHandler) triggerPlatformReconcile(ctx context.Context, q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
	platformList := &mirrorv1.DisconnectedPlatformList{}
	if err := h.client.List(ctx, platformList); err != nil {
		return
	}

	for _, platform := range platformList.Items {
		q.Add(reconcile.Request{
			NamespacedName: types.NamespacedName{
				Name:      platform.Name,
				Namespace: platform.Namespace,
			},
		})
	}
}

type nodeEventHandler struct {
	client client.Client
}

func (h *nodeEventHandler) Create(ctx context.Context, e event.TypedCreateEvent[client.Object], q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
}

func (h *nodeEventHandler) Update(ctx context.Context, e event.TypedUpdateEvent[client.Object], q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
	oldNode, oldOk := e.ObjectOld.(*corev1.Node)
	newNode, newOk := e.ObjectNew.(*corev1.Node)
	if !oldOk || !newOk {
		return
	}

	if _, hasMasterLabel := newNode.Labels["node-role.kubernetes.io/master"]; !hasMasterLabel {
		return
	}

	oldReady := nodeReadyStatus(oldNode)
	newReady := nodeReadyStatus(newNode)
	if oldReady != newReady {
		h.triggerPlatformReconcile(ctx, q)
	}
}

func (h *nodeEventHandler) Delete(ctx context.Context, e event.TypedDeleteEvent[client.Object], q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
	if node, ok := e.Object.(*corev1.Node); ok {
		if _, hasMasterLabel := node.Labels["node-role.kubernetes.io/master"]; hasMasterLabel {
			h.triggerPlatformReconcile(ctx, q)
		}
	}
}

func (h *nodeEventHandler) Generic(ctx context.Context, e event.TypedGenericEvent[client.Object], q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
}

func (h *nodeEventHandler) triggerPlatformReconcile(ctx context.Context, q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
	platformList := &mirrorv1.DisconnectedPlatformList{}
	if err := h.client.List(ctx, platformList); err != nil {
		return
	}
	for _, platform := range platformList.Items {
		q.Add(reconcile.Request{
			NamespacedName: types.NamespacedName{
				Name:      platform.Name,
				Namespace: platform.Namespace,
			},
		})
	}
}

func nodeReadyStatus(node *corev1.Node) corev1.ConditionStatus {
	for _, c := range node.Status.Conditions {
		if c.Type == corev1.NodeReady {
			return c.Status
		}
	}
	return corev1.ConditionUnknown
}

// taskRunEventHandler watches Tekton TaskRuns for mirror-to-intermediate completion
// and restarts OSUS pods so they pick up the freshly mirrored graph-data image
// before the mirror-from-intermediate task begins.
type taskRunEventHandler struct {
	client client.Client
}

func (h *taskRunEventHandler) Create(ctx context.Context, e event.TypedCreateEvent[client.Object], q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
}

func (h *taskRunEventHandler) Update(ctx context.Context, e event.TypedUpdateEvent[client.Object], q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
	h.handleTaskRun(ctx, e.ObjectOld, e.ObjectNew)
}

func (h *taskRunEventHandler) Delete(ctx context.Context, e event.TypedDeleteEvent[client.Object], q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
}

func (h *taskRunEventHandler) Generic(ctx context.Context, e event.TypedGenericEvent[client.Object], q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
}

func (h *taskRunEventHandler) handleTaskRun(ctx context.Context, oldObj, newObj client.Object) {
	logger := log.FromContext(ctx)

	newU, ok := newObj.(*unstructured.Unstructured)
	if !ok {
		return
	}

	// Only react to TaskRuns whose pipeline task name is mirror-to-intermediate
	pipelineTaskName, _, _ := unstructured.NestedString(newU.Object, "metadata", "labels", "tekton.dev/pipelineTask")
	if pipelineTaskName != "mirror-to-intermediate" {
		return
	}

	// Check if the TaskRun just completed successfully
	oldU, ok := oldObj.(*unstructured.Unstructured)
	if !ok {
		return
	}

	oldSucceeded := taskRunSucceeded(oldU)
	newSucceeded := taskRunSucceeded(newU)
	if oldSucceeded || !newSucceeded {
		return
	}

	logger.Info("mirror-to-intermediate TaskRun completed, restarting OSUS pods")

	// Delete OSUS pods to restart them with the fresh graph-data image
	podList := &corev1.PodList{}
	if err := h.client.List(ctx, podList,
		client.InNamespace("openshift-update-service"),
		client.MatchingLabels{"app": "update-service-oc-mirror"},
	); err != nil {
		logger.Error(err, "failed to list OSUS pods")
		return
	}

	for i := range podList.Items {
		if err := h.client.Delete(ctx, &podList.Items[i]); err != nil && !apierrors.IsNotFound(err) {
			logger.Error(err, "failed to delete OSUS pod", "pod", podList.Items[i].Name)
		} else {
			logger.Info("Deleted OSUS pod for restart", "pod", podList.Items[i].Name)
		}
	}
}

func taskRunSucceeded(u *unstructured.Unstructured) bool {
	conditions, found, _ := unstructured.NestedSlice(u.Object, "status", "conditions")
	if !found {
		return false
	}
	for _, c := range conditions {
		cond, ok := c.(map[string]interface{})
		if !ok {
			continue
		}
		if cond["type"] == "Succeeded" && cond["status"] == "True" {
			return true
		}
	}
	return false
}

// proxyEventHandler watches the cluster Proxy CR for proxy configuration changes
// and triggers reconciliation of all DisconnectedPlatform resources so that
// managed deployments, pipelines, and subscriptions pick up the new proxy settings.
type proxyEventHandler struct {
	client client.Client
}

func (h *proxyEventHandler) Create(ctx context.Context, e event.TypedCreateEvent[client.Object], q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
}

func (h *proxyEventHandler) Update(ctx context.Context, e event.TypedUpdateEvent[client.Object], q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
	oldU, oldOk := e.ObjectOld.(*unstructured.Unstructured)
	newU, newOk := e.ObjectNew.(*unstructured.Unstructured)
	if !oldOk || !newOk {
		return
	}

	if newU.GetName() != "cluster" {
		return
	}

	oldHTTP, _, _ := unstructured.NestedString(oldU.Object, "status", "httpProxy")
	newHTTP, _, _ := unstructured.NestedString(newU.Object, "status", "httpProxy")
	oldHTTPS, _, _ := unstructured.NestedString(oldU.Object, "status", "httpsProxy")
	newHTTPS, _, _ := unstructured.NestedString(newU.Object, "status", "httpsProxy")
	oldNoProxy, _, _ := unstructured.NestedString(oldU.Object, "status", "noProxy")
	newNoProxy, _, _ := unstructured.NestedString(newU.Object, "status", "noProxy")

	if oldHTTP == newHTTP && oldHTTPS == newHTTPS && oldNoProxy == newNoProxy {
		return
	}

	log.FromContext(ctx).Info("Cluster proxy configuration changed, triggering reconciliation",
		"oldHttpProxy", oldHTTP, "newHttpProxy", newHTTP,
		"oldHttpsProxy", oldHTTPS, "newHttpsProxy", newHTTPS,
		"oldNoProxy", oldNoProxy, "newNoProxy", newNoProxy)

	platformList := &mirrorv1.DisconnectedPlatformList{}
	if err := h.client.List(ctx, platformList); err != nil {
		return
	}

	for _, platform := range platformList.Items {
		q.Add(reconcile.Request{
			NamespacedName: types.NamespacedName{
				Name:      platform.Name,
				Namespace: platform.Namespace,
			},
		})
	}
}

func (h *proxyEventHandler) Delete(ctx context.Context, e event.TypedDeleteEvent[client.Object], q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
}

func (h *proxyEventHandler) Generic(ctx context.Context, e event.TypedGenericEvent[client.Object], q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
}

// RHTAS Health Check and Self-Healing Functions

func (r *DisconnectedPlatformReconciler) updateStatusFromSecuresignHealth(ctx context.Context, platform *mirrorv1.DisconnectedPlatform) error {
	// Read health status from Securesign (set by RHTASHealthCheck controller)
	securesign := &unstructured.Unstructured{}
	securesign.SetGroupVersionKind(securesignGVK)
	securesign.SetName("mirror-operator-securesign")
	securesign.SetNamespace(architectNamespace)

	if err := r.Get(ctx, client.ObjectKeyFromObject(securesign), securesign); err != nil {
		if apierrors.IsNotFound(err) {
			return nil
		}
		return err
	}

	conditions, found, err := unstructured.NestedSlice(securesign.Object, "status", "conditions")
	if err != nil || !found {
		return nil
	}

	// Look for HealthCheckPassed condition
	for _, cond := range conditions {
		if condMap, ok := cond.(map[string]interface{}); ok {
			if condMap["type"] == "HealthCheckPassed" {
				status, _ := condMap["status"].(string)
				message, _ := condMap["message"].(string)
				reason, _ := condMap["reason"].(string)

				if status == "False" {
					// Health check failed, update platform to Degraded
					r.updateDegradedCondition(ctx, platform, reason, message)
				} else {
					// Health check passed, clear degraded condition
					r.clearDegradedCondition(ctx, platform, "HealthCheckFailed")
					r.clearDegradedCondition(ctx, platform, "AllHealthChecksPassed")
				}
				break
			}
		}
	}

	return nil
}

func (r *DisconnectedPlatformReconciler) updateDegradedCondition(ctx context.Context, platform *mirrorv1.DisconnectedPlatform, reason, message string) {
	// Find and update or add Degraded condition
	now := metav1.Now()
	degradedCondition := metav1.Condition{
		Type:               "Degraded",
		Status:             metav1.ConditionTrue,
		Reason:             reason,
		Message:            message,
		LastTransitionTime: now,
	}

	found := false
	for i := range platform.Status.Conditions {
		if platform.Status.Conditions[i].Type == "Degraded" {
			if platform.Status.Conditions[i].Status != metav1.ConditionTrue ||
				platform.Status.Conditions[i].Reason != reason {
				platform.Status.Conditions[i] = degradedCondition
			}
			found = true
			break
		}
	}

	if !found {
		platform.Status.Conditions = append(platform.Status.Conditions, degradedCondition)
	}

	if platform.Status.Phase != mirrorv1.PlatformPhaseError {
		platform.Status.Phase = "Degraded"
	}
}

func (r *DisconnectedPlatformReconciler) clearDegradedCondition(ctx context.Context, platform *mirrorv1.DisconnectedPlatform, reason string) {
	// Remove or update Degraded condition for this specific reason
	for i := range platform.Status.Conditions {
		if platform.Status.Conditions[i].Type == "Degraded" && platform.Status.Conditions[i].Reason == reason {
			if platform.Status.Conditions[i].Status == metav1.ConditionFalse &&
				platform.Status.Conditions[i].Reason == "HealthCheckPassed" &&
				platform.Status.Conditions[i].Message == "Health check passed" {
				break
			}
			platform.Status.Conditions[i].Status = metav1.ConditionFalse
			platform.Status.Conditions[i].Reason = "HealthCheckPassed"
			platform.Status.Conditions[i].LastTransitionTime = metav1.Now()
			platform.Status.Conditions[i].Message = "Health check passed"
			break
		}
	}

	// If all degraded conditions are cleared, set phase back to Ready
	allCleared := true
	for _, cond := range platform.Status.Conditions {
		if cond.Type == "Degraded" && cond.Status == metav1.ConditionTrue {
			allCleared = false
			break
		}
	}

	if allCleared && platform.Status.Phase == "Degraded" {
		platform.Status.Phase = mirrorv1.PlatformPhaseReady
	}
}

func (r *DisconnectedPlatformReconciler) performRHTASHealthChecks(ctx context.Context, platform *mirrorv1.DisconnectedPlatform) error {
	cfg := platform.Spec.Connected.RHTAS
	if cfg == nil || cfg.OIDC == nil || cfg.OIDC.Managed == nil || !cfg.OIDC.Managed.Enabled {
		return nil
	}

	logger := log.FromContext(ctx)

	// Check 1: Verify TUF doesn't have tsa.certchain.pem key
	if err := r.checkAndFixTUFKeys(ctx); err != nil {
		logger.Error(err, "Failed to check/fix TUF keys")
	}

	// Check 2: Verify Fulcio can reach Keycloak
	if err := r.checkFulcioKeycloakConnectivity(ctx); err != nil {
		logger.Error(err, "Failed to verify Fulcio-Keycloak connectivity")
	}

	return nil
}

func (r *DisconnectedPlatformReconciler) checkAndFixTUFKeys(ctx context.Context) error {
	securesign := &unstructured.Unstructured{}
	securesign.SetGroupVersionKind(securesignGVK)
	securesign.SetName("mirror-operator-securesign")
	securesign.SetNamespace(architectNamespace)

	if err := r.Get(ctx, client.ObjectKeyFromObject(securesign), securesign); err != nil {
		if apierrors.IsNotFound(err) {
			return nil // Securesign not created yet
		}
		return err
	}

	// Check TUF keys for tsa.certchain.pem
	keys, found, err := unstructured.NestedSlice(securesign.Object, "spec", "tuf", "keys")
	if err != nil || !found {
		return nil
	}

	hasTSAKey := false
	tsaKeyIndex := -1
	for i, key := range keys {
		if keyMap, ok := key.(map[string]interface{}); ok {
			if name, _ := keyMap["name"].(string); name == "tsa.certchain.pem" {
				hasTSAKey = true
				tsaKeyIndex = i
				break
			}
		}
	}

	if hasTSAKey {
		log.FromContext(ctx).Info("Detected tsa.certchain.pem in TUF keys, removing it to unblock TUF deployment")

		// Remove the TSA key
		newKeys := make([]interface{}, 0, len(keys)-1)
		for i, key := range keys {
			if i != tsaKeyIndex {
				newKeys = append(newKeys, key)
			}
		}

		if err := unstructured.SetNestedSlice(securesign.Object, newKeys, "spec", "tuf", "keys"); err != nil {
			return fmt.Errorf("failed to update TUF keys: %w", err)
		}

		if err := r.Update(ctx, securesign); err != nil {
			return fmt.Errorf("failed to patch Securesign to remove tsa.certchain.pem: %w", err)
		}

		log.FromContext(ctx).Info("Successfully removed tsa.certchain.pem from TUF keys")
	}

	return nil
}

func (r *DisconnectedPlatformReconciler) checkFulcioKeycloakConnectivity(ctx context.Context) error {
	// Check Securesign status to see if Fulcio is ready
	securesign := &unstructured.Unstructured{}
	securesign.SetGroupVersionKind(securesignGVK)
	securesign.SetName("mirror-operator-securesign")
	securesign.SetNamespace(architectNamespace)

	if err := r.Get(ctx, client.ObjectKeyFromObject(securesign), securesign); err != nil {
		if apierrors.IsNotFound(err) {
			return nil // Securesign not created yet
		}
		return err
	}

	// Check if Fulcio pod has high restart count (indicating crash loop)
	podList := &corev1.PodList{}
	if err := r.List(ctx, podList, client.InNamespace(architectNamespace), client.MatchingLabels{"app": "fulcio-server"}); err != nil {
		return err
	}

	if len(podList.Items) == 0 {
		return nil
	}

	pod := podList.Items[0]

	// Check if pod has high restart count (likely failing to connect to Keycloak on startup)
	for _, containerStatus := range pod.Status.ContainerStatuses {
		if containerStatus.RestartCount > 3 {
			// High restart count indicates the pod is crash looping
			// This is often due to Keycloak not being ready when Fulcio started
			log.FromContext(ctx).Info("Fulcio pod has high restart count, may indicate Keycloak connectivity issue during startup",
				"pod", pod.Name,
				"restartCount", containerStatus.RestartCount)

			// Check if Keycloak is ready now
			kc := &unstructured.Unstructured{}
			kc.SetGroupVersionKind(keycloakGVK)
			kc.SetName("mirror-operator-keycloak")
			kc.SetNamespace(architectNamespace)

			if err := r.Get(ctx, client.ObjectKeyFromObject(kc), kc); err == nil {
				conditions, _, _ := unstructured.NestedSlice(kc.Object, "status", "conditions")
				for _, cond := range conditions {
					condMap := cond.(map[string]interface{})
					if condMap["type"] == "Ready" && condMap["status"] == "True" {
						// Keycloak is ready now, restart Fulcio to retry connection
						log.FromContext(ctx).Info("Keycloak is ready, restarting Fulcio pod to establish connection", "pod", pod.Name)

						if err := r.Delete(ctx, &pod); err != nil {
							return fmt.Errorf("failed to restart Fulcio pod: %w", err)
						}

						log.FromContext(ctx).Info("Successfully restarted Fulcio pod")
						break
					}
				}
			}
		}
	}

	return nil
}

func (r *DisconnectedPlatformReconciler) setErrorCondition(platform *mirrorv1.DisconnectedPlatform, reason, message string) {
	// Check if condition already exists with same status
	for i, c := range platform.Status.Conditions {
		if c.Type == "Ready" {
			// Condition exists - only update if status, reason, or message changed
			if c.Status == metav1.ConditionFalse && c.Reason == reason && c.Message == message {
				// No change needed
				return
			}
			// Update with new values, preserve LastTransitionTime if status didn't change
			lastTransition := c.LastTransitionTime
			if c.Status != metav1.ConditionFalse {
				lastTransition = metav1.Now()
			}
			platform.Status.Conditions[i] = metav1.Condition{
				Type:               "Ready",
				Status:             metav1.ConditionFalse,
				ObservedGeneration: platform.Generation,
				LastTransitionTime: lastTransition,
				Reason:             reason,
				Message:            message,
			}
			return
		}
	}

	// Condition doesn't exist, add it
	platform.Status.Conditions = append(platform.Status.Conditions, metav1.Condition{
		Type:               "Ready",
		Status:             metav1.ConditionFalse,
		ObservedGeneration: platform.Generation,
		LastTransitionTime: metav1.Now(),
		Reason:             reason,
		Message:            message,
	})
}

func (r *DisconnectedPlatformReconciler) setReadyCondition(platform *mirrorv1.DisconnectedPlatform, reason, message string) {
	// Check if condition already exists with same status
	for i, c := range platform.Status.Conditions {
		if c.Type == "Ready" {
			// Condition exists - only update if status, reason, or message changed
			if c.Status == metav1.ConditionTrue && c.Reason == reason && c.Message == message &&
				c.ObservedGeneration == platform.Generation {
				// No change needed
				return
			}
			// Update with new values, preserve LastTransitionTime if status didn't change
			lastTransition := c.LastTransitionTime
			if c.Status != metav1.ConditionTrue {
				lastTransition = metav1.Now()
			}
			platform.Status.Conditions[i] = metav1.Condition{
				Type:               "Ready",
				Status:             metav1.ConditionTrue,
				ObservedGeneration: platform.Generation,
				LastTransitionTime: lastTransition,
				Reason:             reason,
				Message:            message,
			}
			return
		}
	}

	// Condition doesn't exist, add it
	platform.Status.Conditions = append(platform.Status.Conditions, metav1.Condition{
		Type:               "Ready",
		Status:             metav1.ConditionTrue,
		ObservedGeneration: platform.Generation,
		LastTransitionTime: metav1.Now(),
		Reason:             reason,
		Message:            message,
	})
}

func (r *DisconnectedPlatformReconciler) configureOpenShiftOAuth(ctx context.Context, keycloakHost string) error {
	logger := log.FromContext(ctx)

	// Get Keycloak admin credentials
	adminSecret := &corev1.Secret{}
	if err := r.Get(ctx, client.ObjectKey{
		Name:      "mirror-operator-keycloak-initial-admin",
		Namespace: architectNamespace,
	}, adminSecret); err != nil {
		return fmt.Errorf("failed to get Keycloak admin credentials: %w", err)
	}

	adminUser := string(adminSecret.Data["username"])
	adminPassword := string(adminSecret.Data["password"])

	// Get OpenShift API server URL for Keycloak openshift-v4 provider baseUrl
	infrastructure := &unstructured.Unstructured{}
	infrastructure.SetGroupVersionKind(schema.GroupVersionKind{
		Group:   "config.openshift.io",
		Version: "v1",
		Kind:    "Infrastructure",
	})
	infrastructure.SetName("cluster")
	if err := r.Get(ctx, client.ObjectKeyFromObject(infrastructure), infrastructure); err != nil {
		return fmt.Errorf("failed to get cluster infrastructure: %w", err)
	}
	apiServerURL, _, _ := unstructured.NestedString(infrastructure.Object, "status", "apiServerURL")
	if apiServerURL == "" {
		return fmt.Errorf("apiServerURL not found in cluster infrastructure")
	}

	httpClient := &http.Client{
		Transport: &http.Transport{
			TLSClientConfig: &tls.Config{InsecureSkipVerify: true},
		},
	}

	// Get admin access token
	tokenURL := fmt.Sprintf("https://%s/realms/master/protocol/openid-connect/token", keycloakHost)
	tokenData := url.Values{}
	tokenData.Set("grant_type", "password")
	tokenData.Set("client_id", "admin-cli")
	tokenData.Set("username", adminUser)
	tokenData.Set("password", adminPassword)

	tokenResp, err := httpClient.PostForm(tokenURL, tokenData)
	if err != nil {
		return fmt.Errorf("failed to get admin token: %w", err)
	}
	defer tokenResp.Body.Close()

	if tokenResp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(tokenResp.Body)
		return fmt.Errorf("failed to get admin token: status %d, body: %s", tokenResp.StatusCode, string(body))
	}

	var tokenResult map[string]interface{}
	if err := json.NewDecoder(tokenResp.Body).Decode(&tokenResult); err != nil {
		return fmt.Errorf("failed to decode token response: %w", err)
	}

	adminToken, ok := tokenResult["access_token"].(string)
	if !ok || adminToken == "" {
		return fmt.Errorf("no access token in response")
	}

	// Configure OpenShift OAuth for both realms
	realms := []string{"trusted-artifact-signer", "trustify"}
	for _, realmName := range realms {
		if err := r.addOpenShiftIdentityProvider(ctx, keycloakHost, realmName, apiServerURL, adminToken, httpClient); err != nil {
			logger.Error(err, "failed to add OpenShift IdP to realm", "realm", realmName)
			// Continue with other realms
		} else {
			logger.Info("Configured OpenShift OAuth for realm", "realm", realmName)
		}
	}

	return nil
}

func (r *DisconnectedPlatformReconciler) addOpenShiftIdentityProvider(ctx context.Context, keycloakHost, realmName, apiServerURL, adminToken string, httpClient *http.Client) error {
	logger := log.FromContext(ctx)

	// Check if OpenShift identity provider already exists
	idpURL := fmt.Sprintf("https://%s/admin/realms/%s/identity-provider/instances", keycloakHost, realmName)
	req, _ := http.NewRequest("GET", idpURL, nil)
	req.Header.Set("Authorization", "Bearer "+adminToken)

	resp, err := httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("failed to list identity providers: %w", err)
	}
	defer resp.Body.Close()

	var idps []map[string]interface{}
	if err := json.NewDecoder(resp.Body).Decode(&idps); err != nil {
		return fmt.Errorf("failed to decode identity providers: %w", err)
	}

	// Check if OpenShift IdP already exists
	idpExists := false
	for _, idp := range idps {
		if alias, ok := idp["alias"].(string); ok && alias == "openshift" {
			idpExists = true
			break
		}
	}

	// Get or create OpenShift OAuth client in OpenShift
	oauthClient := &unstructured.Unstructured{}
	oauthClient.SetGroupVersionKind(schema.GroupVersionKind{
		Group:   "oauth.openshift.io",
		Version: "v1",
		Kind:    "OAuthClient",
	})
	oauthClient.SetName("keycloak-" + realmName)

	redirectURL := fmt.Sprintf("https://%s/realms/%s/broker/openshift/endpoint", keycloakHost, realmName)

	if err := r.Get(ctx, client.ObjectKeyFromObject(oauthClient), oauthClient); apierrors.IsNotFound(err) {
		// Generate a random client secret
		clientSecret := generateRandomString(32)

		unstructured.SetNestedField(oauthClient.Object, clientSecret, "secret")
		unstructured.SetNestedField(oauthClient.Object, "prompt", "grantMethod")
		unstructured.SetNestedStringSlice(oauthClient.Object, []string{redirectURL}, "redirectURIs")

		if err := r.Create(ctx, oauthClient); err != nil {
			return fmt.Errorf("failed to create OAuthClient: %w", err)
		}
		logger.Info("Created OpenShift OAuthClient", "name", oauthClient.GetName())
	} else if err != nil {
		return fmt.Errorf("failed to check OAuthClient: %w", err)
	}

	// Get the client secret
	clientSecret, _, _ := unstructured.NestedString(oauthClient.Object, "secret")
	if clientSecret == "" {
		return fmt.Errorf("OAuthClient secret is empty")
	}

	// If IdP already exists, update its client secret
	if idpExists {
		// Get the full IdP configuration first
		getURL := fmt.Sprintf("https://%s/admin/realms/%s/identity-provider/instances/openshift", keycloakHost, realmName)
		req, _ = http.NewRequest("GET", getURL, nil)
		req.Header.Set("Authorization", "Bearer "+adminToken)

		resp, err = httpClient.Do(req)
		if err != nil {
			return fmt.Errorf("failed to get identity provider: %w", err)
		}
		defer resp.Body.Close()

		var existingIdP map[string]interface{}
		if err := json.NewDecoder(resp.Body).Decode(&existingIdP); err != nil {
			return fmt.Errorf("failed to decode identity provider: %w", err)
		}

		// Update the client secret and profile settings in the config
		if config, ok := existingIdP["config"].(map[string]interface{}); ok {
			config["clientSecret"] = clientSecret
			config["baseUrl"] = apiServerURL
		}

		// Set updateProfileFirstLoginMode to "off" to prevent profile update prompts
		// Set username template to use preferred_username from OpenShift
		existingIdP["updateProfileFirstLoginMode"] = "off"
		existingIdP["config"].(map[string]interface{})["userInfoUrl"] = apiServerURL + "/apis/user.openshift.io/v1/users/~"

		// PUT the updated IdP configuration
		updateJSON, _ := json.Marshal(existingIdP)
		req, _ = http.NewRequest("PUT", getURL, bytes.NewReader(updateJSON))
		req.Header.Set("Authorization", "Bearer "+adminToken)
		req.Header.Set("Content-Type", "application/json")

		resp, err = httpClient.Do(req)
		if err != nil {
			return fmt.Errorf("failed to update identity provider: %w", err)
		}
		defer resp.Body.Close()

		if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusNoContent {
			body, _ := io.ReadAll(resp.Body)
			return fmt.Errorf("failed to update identity provider secret: status %d, body: %s", resp.StatusCode, string(body))
		}

		logger.Info("Updated OpenShift identity provider client secret and profile settings", "realm", realmName)

		// Configure realm to skip profile review for federated users
		if err := r.configureRealmProfileSettings(ctx, keycloakHost, realmName, adminToken, httpClient); err != nil {
			logger.Error(err, "failed to configure realm profile settings", "realm", realmName)
		}

		return nil
	}

	// Create OpenShift identity provider in Keycloak using openshift-v4 provider
	idpConfig := map[string]interface{}{
		"alias":                       "openshift",
		"displayName":                 "OpenShift",
		"providerId":                  "openshift-v4",
		"enabled":                     true,
		"trustEmail":                  true,
		"firstBrokerLoginFlowAlias":   "first broker login",
		"updateProfileFirstLoginMode": "off", // Don't prompt for profile updates
		"config": map[string]interface{}{
			"baseUrl":      apiServerURL,
			"clientId":     "keycloak-" + realmName,
			"clientSecret": clientSecret,
			"defaultScope": "user:full",
			"userInfoUrl":  apiServerURL + "/apis/user.openshift.io/v1/users/~",
		},
	}

	idpJSON, _ := json.Marshal(idpConfig)
	req, _ = http.NewRequest("POST", idpURL, bytes.NewBuffer(idpJSON))
	req.Header.Set("Authorization", "Bearer "+adminToken)
	req.Header.Set("Content-Type", "application/json")

	resp, err = httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("failed to create identity provider: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusCreated {
		body, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("failed to create identity provider: status %d, body: %s", resp.StatusCode, string(body))
	}

	logger.Info("Successfully added OpenShift identity provider", "realm", realmName)

	// Configure realm to skip profile review for federated users
	if err := r.configureRealmProfileSettings(ctx, keycloakHost, realmName, adminToken, httpClient); err != nil {
		logger.Error(err, "failed to configure realm profile settings", "realm", realmName)
	}

	return nil
}

func (r *DisconnectedPlatformReconciler) configureRealmProfileSettings(ctx context.Context, keycloakHost, realmName, adminToken string, httpClient *http.Client) error {
	logger := log.FromContext(ctx)

	// Get the "first broker login" authentication flow
	flowURL := fmt.Sprintf("https://%s/admin/realms/%s/authentication/flows/first%%20broker%%20login/executions", keycloakHost, realmName)
	req, _ := http.NewRequest("GET", flowURL, nil)
	req.Header.Set("Authorization", "Bearer "+adminToken)

	resp, err := httpClient.Do(req)
	if err != nil {
		logger.Error(err, "failed to get authentication flow", "realm", realmName)
		return fmt.Errorf("failed to get authentication flow: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		logger.Error(fmt.Errorf("unexpected status"), "failed to get authentication flow", "status", resp.StatusCode, "body", string(body))
		return fmt.Errorf("failed to get authentication flow: status %d", resp.StatusCode)
	}

	var executions []map[string]interface{}
	if err := json.NewDecoder(resp.Body).Decode(&executions); err != nil {
		return fmt.Errorf("failed to decode executions: %w", err)
	}

	logger.Info("Found authentication flow executions", "realm", realmName, "count", len(executions))

	// Find the "Review Profile" execution and set its requirement to DISABLED
	for i, execution := range executions {
		if displayName, ok := execution["displayName"].(string); ok && displayName == "Review Profile" {
			logger.Info("Found Review Profile execution", "realm", realmName)

			// Check current requirement
			currentReq, _ := execution["requirement"].(string)
			if currentReq == "DISABLED" {
				logger.Info("Review Profile already disabled", "realm", realmName)
				continue
			}

			// Update the execution requirement to DISABLED
			execution["requirement"] = "DISABLED"
			executions[i] = execution

			// Update via the flow executions endpoint
			updateURL := fmt.Sprintf("https://%s/admin/realms/%s/authentication/flows/first%%20broker%%20login/executions", keycloakHost, realmName)

			// PUT the updated execution back
			execJSON, _ := json.Marshal(execution)
			updateReq, _ := http.NewRequest("PUT", updateURL, bytes.NewReader(execJSON))
			updateReq.Header.Set("Authorization", "Bearer "+adminToken)
			updateReq.Header.Set("Content-Type", "application/json")

			updateResp, err := httpClient.Do(updateReq)
			if err != nil {
				logger.Error(err, "failed to disable Review Profile execution", "realm", realmName)
			} else {
				defer updateResp.Body.Close()
				if updateResp.StatusCode == http.StatusNoContent || updateResp.StatusCode == http.StatusAccepted {
					logger.Info("Disabled Review Profile execution to skip profile updates", "realm", realmName)
				} else {
					body, _ := io.ReadAll(updateResp.Body)
					logger.Error(fmt.Errorf("unexpected status"), "failed to disable Review Profile",
						"realm", realmName, "status", updateResp.StatusCode, "body", string(body))
				}
			}
			break
		}
	}

	return nil
}

func (r *DisconnectedPlatformReconciler) addOpenShiftAttributeMappers(ctx context.Context, keycloakHost, realmName, adminToken string, httpClient *http.Client) error {
	logger := log.FromContext(ctx)

	// Add username mapper to handle usernames with special characters like "kube:admin"
	// Note: We don't need hardcoded attribute mappers for email/firstName/lastName
	// because we set updateProfileFirstLoginMode to "off" which skips the profile update screen
	mappers := []map[string]interface{}{
		{
			"name":                   "username-mapper",
			"identityProviderAlias":  "openshift",
			"identityProviderMapper": "oidc-username-idp-mapper",
			"config": map[string]interface{}{
				"template": "${CLAIM.preferred_username}",
			},
		},
	}

	for _, mapper := range mappers {
		mapperJSON, _ := json.Marshal(mapper)
		mapperURL := fmt.Sprintf("https://%s/admin/realms/%s/identity-provider/instances/openshift/mappers", keycloakHost, realmName)
		req, _ := http.NewRequest("POST", mapperURL, bytes.NewReader(mapperJSON))
		req.Header.Set("Authorization", "Bearer "+adminToken)
		req.Header.Set("Content-Type", "application/json")

		resp, err := httpClient.Do(req)
		if err != nil {
			logger.Error(err, "failed to create attribute mapper", "mapper", mapper["name"])
			continue
		}
		defer resp.Body.Close()

		if resp.StatusCode != http.StatusCreated && resp.StatusCode != http.StatusConflict {
			body, _ := io.ReadAll(resp.Body)
			logger.Error(fmt.Errorf("unexpected status"), "failed to create attribute mapper",
				"mapper", mapper["name"], "status", resp.StatusCode, "body", string(body))
		} else {
			logger.Info("Added attribute mapper", "mapper", mapper["name"], "realm", realmName)
		}
	}

	return nil
}

// ensureQuayCredentials creates a robot account in managed Quay and merges credentials into pull-secret
func (r *DisconnectedPlatformReconciler) ensureQuayCredentials(ctx context.Context, platform *mirrorv1.DisconnectedPlatform) error {
	logger := log.FromContext(ctx)

	// Get Quay hostname
	quayRegistry := &unstructured.Unstructured{}
	quayRegistry.SetGroupVersionKind(schema.GroupVersionKind{
		Group:   "quay.redhat.com",
		Version: "v1",
		Kind:    "QuayRegistry",
	})
	quayRegistry.SetName("mirror-operator-quay")
	quayRegistry.SetNamespace(architectNamespace)

	if err := r.Get(ctx, client.ObjectKeyFromObject(quayRegistry), quayRegistry); err != nil {
		return fmt.Errorf("failed to get QuayRegistry: %w", err)
	}

	hostname, err := r.getQuayHostname(ctx, quayRegistry)
	if err != nil || hostname == "" {
		logger.Info("Quay hostname not yet available, skipping credential setup")
		return nil
	}

	robotShortName := "mirroroperator"
	robotFullName := "mirror+" + robotShortName

	// Reuse the persisted robot credentials instead of executing into Quay on every reconcile.
	cachedCredentials := &corev1.Secret{}
	if err := r.Get(ctx, client.ObjectKey{Name: "quay-robot-credentials", Namespace: architectNamespace}, cachedCredentials); err == nil {
		if string(cachedCredentials.Data["username"]) == robotFullName && len(cachedCredentials.Data["token"]) > 0 {
			return nil
		}
	} else if !apierrors.IsNotFound(err) {
		return fmt.Errorf("failed to get cached Quay robot credentials: %w", err)
	}

	robotToken, err := r.ensureQuayRobotViaPython(ctx, "mirror", robotShortName)
	if err != nil {
		return fmt.Errorf("failed to ensure Quay robot account: %w", err)
	}

	// Save robot credentials to secret for reuse by addQuayCredentialsIfNeeded
	if err := r.saveQuayRobotCredentials(ctx, robotFullName, robotToken); err != nil {
		logger.Error(err, "failed to save robot credentials")
	}

	logger.Info("Successfully configured Quay credentials", "registry", hostname, "robot", robotFullName)
	return nil
}

// reconcileArtifactsBucket creates an ObjectBucketClaim for storing collection artifacts
func (r *DisconnectedPlatformReconciler) reconcileArtifactsBucket(ctx context.Context, platform *mirrorv1.DisconnectedPlatform) error {
	logger := log.FromContext(ctx)
	namespace := architectNamespace

	// Define ObjectBucketClaim
	obc := &unstructured.Unstructured{}
	obc.SetGroupVersionKind(schema.GroupVersionKind{
		Group:   "objectbucket.io",
		Version: "v1alpha1",
		Kind:    "ObjectBucketClaim",
	})
	obc.SetName("collection-artifacts")
	obc.SetNamespace(namespace)

	// Check if OBC already exists
	existing := &unstructured.Unstructured{}
	existing.SetGroupVersionKind(obc.GroupVersionKind())
	err := r.Get(ctx, client.ObjectKeyFromObject(obc), existing)
	if err == nil {
		// OBC exists, nothing to do
		return nil
	}
	if !apierrors.IsNotFound(err) {
		return fmt.Errorf("failed to get ObjectBucketClaim: %w", err)
	}

	// Create OBC
	spec := map[string]interface{}{
		"generateBucketName": "collection-artifacts",
		"storageClassName":   "openshift-storage.noobaa.io",
	}
	obc.Object["spec"] = spec

	if err := ctrl.SetControllerReference(platform, obc, r.Scheme); err != nil {
		return fmt.Errorf("failed to set owner reference on OBC: %w", err)
	}

	if err := r.Create(ctx, obc); err != nil {
		return fmt.Errorf("failed to create ObjectBucketClaim: %w", err)
	}

	logger.Info("Created ObjectBucketClaim for collection artifacts")
	return nil
}

// syncS3ConfigToSecret merges S3 configuration from ConfigMap into Secret
func (r *DisconnectedPlatformReconciler) syncS3ConfigToSecret(ctx context.Context, platform *mirrorv1.DisconnectedPlatform) error {
	logger := log.FromContext(ctx)
	namespace := architectNamespace

	// Get the ConfigMap created by OBC
	cm := &corev1.ConfigMap{}
	if err := r.Get(ctx, types.NamespacedName{Name: "collection-artifacts", Namespace: namespace}, cm); err != nil {
		if apierrors.IsNotFound(err) {
			// ConfigMap not created yet by OBC, skip
			return nil
		}
		return fmt.Errorf("failed to get collection-artifacts ConfigMap: %w", err)
	}

	// Get the Secret created by OBC
	secret := &corev1.Secret{}
	if err := r.Get(ctx, types.NamespacedName{Name: "collection-artifacts", Namespace: namespace}, secret); err != nil {
		if apierrors.IsNotFound(err) {
			// Secret not created yet by OBC, skip
			return nil
		}
		return fmt.Errorf("failed to get collection-artifacts Secret: %w", err)
	}

	// Check if secret already has the required fields
	if secret.Data == nil {
		secret.Data = make(map[string][]byte)
	}

	needsUpdate := false

	// Add S3_BUCKET from BUCKET_NAME
	if bucketName, ok := cm.Data["BUCKET_NAME"]; ok && bucketName != "" {
		if string(secret.Data["S3_BUCKET"]) != bucketName {
			secret.Data["S3_BUCKET"] = []byte(bucketName)
			needsUpdate = true
		}
	}

	// Add S3_ENDPOINT - use external route instead of internal service
	s3Endpoint := ""
	if bucketHost, ok := cm.Data["BUCKET_HOST"]; ok && bucketHost == "s3.openshift-storage.svc" {
		// Get the external S3 route for browser-accessible downloads
		s3Route := &unstructured.Unstructured{}
		s3Route.SetGroupVersionKind(schema.GroupVersionKind{
			Group:   "route.openshift.io",
			Version: "v1",
			Kind:    "Route",
		})
		if err := r.Get(ctx, types.NamespacedName{Name: "s3", Namespace: "openshift-storage"}, s3Route); err == nil {
			if host, found, _ := unstructured.NestedString(s3Route.Object, "spec", "host"); found && host != "" {
				s3Endpoint = fmt.Sprintf("https://%s", host)
			}
		}
	}
	if s3Endpoint != "" && string(secret.Data["S3_ENDPOINT"]) != s3Endpoint {
		secret.Data["S3_ENDPOINT"] = []byte(s3Endpoint)
		needsUpdate = true
	}

	// Add AWS_REGION from BUCKET_REGION (default to us-east-1 if empty)
	region := cm.Data["BUCKET_REGION"]
	if region == "" {
		region = "us-east-1"
	}
	if string(secret.Data["AWS_REGION"]) != region {
		secret.Data["AWS_REGION"] = []byte(region)
		needsUpdate = true
	}

	if needsUpdate {
		if err := r.Update(ctx, secret); err != nil {
			return fmt.Errorf("failed to update collection-artifacts Secret: %w", err)
		}
		logger.Info("Updated collection-artifacts Secret with S3 configuration from ConfigMap")
	}

	return nil
}

// generateRandomPassword generates a random password
func generateRandomPassword(length int) string {
	const charset = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789"
	password := make([]byte, length)
	for i := range password {
		password[i] = charset[sha256.Sum256([]byte(fmt.Sprintf("%d%d", time.Now().UnixNano(), i)))[0]%byte(len(charset))]
	}
	return string(password)
}

// ensureQuayAPIToken ensures we have a Quay API token, bootstrapping if needed
func (r *DisconnectedPlatformReconciler) ensureQuayAPIToken(ctx context.Context) (string, error) {
	logger := log.FromContext(ctx)

	// Check if we already have an API token saved
	tokenSecret := &corev1.Secret{}
	tokenSecret.SetName("quay-api-token")
	tokenSecret.SetNamespace(architectNamespace)

	if err := r.Get(ctx, client.ObjectKeyFromObject(tokenSecret), tokenSecret); err == nil {
		// Token exists, return it
		if token, ok := tokenSecret.Data["token"]; ok && len(token) > 0 {
			logger.Info("Found existing Quay API token")
			return string(token), nil
		}
	}

	// No token found, need to bootstrap
	logger.Info("No Quay API token found, bootstrapping")
	token, err := r.bootstrapQuayAPIToken(ctx)
	if err != nil {
		return "", fmt.Errorf("failed to bootstrap Quay API token: %w", err)
	}

	// Save token to secret for future use
	tokenSecret.Data = map[string][]byte{
		"token": []byte(token),
	}
	if err := r.Create(ctx, tokenSecret); err != nil && !apierrors.IsAlreadyExists(err) {
		return "", fmt.Errorf("failed to save API token: %w", err)
	}

	logger.Info("Successfully bootstrapped Quay API token")
	return token, nil
}

// bootstrapQuayAPIToken ensures admin user exists in Quay (deprecated - no longer used)
// Kept for backwards compatibility but we now use Python API directly for all operations
func (r *DisconnectedPlatformReconciler) bootstrapQuayAPIToken(ctx context.Context) (string, error) {
	// No longer needed - we use Python API directly for robot creation
	// Just return a dummy token to satisfy the interface
	return "unused", nil
}

// execInQuayPod executes a Python script in the Quay pod using proper client-go implementation
func (r *DisconnectedPlatformReconciler) execInQuayPod(ctx context.Context, namespace, pythonScript string) (string, error) {
	logger := log.FromContext(ctx)

	// Find Quay pod
	podList := &corev1.PodList{}
	if err := r.List(ctx, podList, client.InNamespace(namespace), client.MatchingLabels{"quay-component": "quay-app"}); err != nil {
		return "", fmt.Errorf("failed to list Quay pods: %w", err)
	}

	if len(podList.Items) == 0 {
		return "", fmt.Errorf("no Quay pods found")
	}

	pod := &podList.Items[0]
	podName := pod.Name

	// Find a ready container
	containerName := ""
	for _, container := range pod.Spec.Containers {
		containerName = container.Name
		break
	}
	if containerName == "" {
		return "", fmt.Errorf("no containers found in pod %s", podName)
	}

	logger.Info("Executing Python script in Quay pod", "pod", podName, "container", containerName)

	// Step 1: Copy script to pod using tar/exec (similar to kubectl cp)
	// We'll write the script directly via stdin with a command
	writeScriptCommand := []string{"sh", "-c", "cat > /tmp/bootstrap.py"}
	if err := r.execCommandInPod(ctx, namespace, podName, containerName, writeScriptCommand, strings.NewReader(pythonScript), io.Discard, io.Discard); err != nil {
		return "", fmt.Errorf("failed to copy script to pod: %w", err)
	}

	// Step 2: Execute the Python script
	stdout := &bytes.Buffer{}
	stderr := &bytes.Buffer{}
	execCommand := []string{"python", "/tmp/bootstrap.py"}
	if err := r.execCommandInPod(ctx, namespace, podName, containerName, execCommand, nil, stdout, stderr); err != nil {
		return "", fmt.Errorf("failed to execute script: %w (stderr: %s)", err, stderr.String())
	}

	// Extract the last line which should be the token (previous lines are stderr messages)
	lines := strings.Split(strings.TrimSpace(stdout.String()), "\n")
	if len(lines) == 0 {
		return "", fmt.Errorf("script returned no output")
	}
	token := strings.TrimSpace(lines[len(lines)-1])

	return token, nil
}

// execCommandInPod executes a command in a pod using the Kubernetes exec API
func (r *DisconnectedPlatformReconciler) execCommandInPod(ctx context.Context, namespace, podName, containerName string, command []string, stdin io.Reader, stdout, stderr io.Writer) error {
	if r.ClientSet == nil || r.RESTConfig == nil {
		return fmt.Errorf("ClientSet or RESTConfig not initialized")
	}

	req := r.ClientSet.CoreV1().RESTClient().Post().
		Resource("pods").
		Name(podName).
		Namespace(namespace).
		SubResource("exec").
		VersionedParams(&corev1.PodExecOptions{
			Container: containerName,
			Command:   command,
			Stdin:     stdin != nil,
			Stdout:    stdout != nil,
			Stderr:    stderr != nil,
			TTY:       false,
		}, scheme.ParameterCodec)

	exec, err := remotecommand.NewSPDYExecutor(r.RESTConfig, "POST", req.URL())
	if err != nil {
		return fmt.Errorf("failed to create executor: %w", err)
	}

	err = exec.StreamWithContext(ctx, remotecommand.StreamOptions{
		Stdin:  stdin,
		Stdout: stdout,
		Stderr: stderr,
		Tty:    false,
	})
	if err != nil {
		return fmt.Errorf("failed to execute command: %w", err)
	}

	return nil
}

// saveQuayRobotCredentials saves robot credentials to a secret for reuse
func (r *DisconnectedPlatformReconciler) saveQuayRobotCredentials(ctx context.Context, robotName, robotToken string) error {
	secret := &corev1.Secret{}
	secret.SetName("quay-robot-credentials")
	secret.SetNamespace(architectNamespace)

	secret.Data = map[string][]byte{
		"username": []byte(robotName),
		"token":    []byte(robotToken),
	}

	// Create or update
	existing := &corev1.Secret{}
	if err := r.Get(ctx, client.ObjectKeyFromObject(secret), existing); err == nil {
		// Update existing
		secret.SetResourceVersion(existing.GetResourceVersion())
		return r.Update(ctx, secret)
	} else if apierrors.IsNotFound(err) {
		// Create new
		return r.Create(ctx, secret)
	} else {
		return err
	}
}

// ensureQuayRobotViaPython creates or retrieves a robot account using Python API in Quay pod
func (r *DisconnectedPlatformReconciler) ensureQuayRobotViaPython(ctx context.Context, orgName, robotShortName string) (string, error) {
	logger := log.FromContext(ctx)

	// Python script to create/get robot account and add to owners team
	pythonScript := `
import os
import sys
from app import app
from data import model
from data.database import configure

# Initialize database
configure(app.config)

org_name = "` + orgName + `"
robot_short_name = "` + robotShortName + `"
robot_full_name = org_name + "+" + robot_short_name

try:
    # Ensure initialization user exists
    init_username = "mirroroperator-init"
    init_email = "mirroroperator@example.com"
    try:
        init_user = model.user.get_user(init_username)
        print(f"Init user {init_username} already exists", file=sys.stderr)
    except:
        print(f"Creating init user {init_username}", file=sys.stderr)
        # Create initialization user (will be the org owner)
        init_user = model.user.create_user(init_username, init_email, "", auto_verify=True)
        init_user.verified = True
        init_user.save()
        print(f"Init user {init_username} created and verified", file=sys.stderr)

    # Get or create organization
    try:
        org = model.organization.get_organization(org_name)
        print(f"Organization {org_name} already exists", file=sys.stderr)
    except:
        print(f"Organization {org_name} not found, creating it", file=sys.stderr)
        # Create organization directly in database to avoid team member constraint issues
        from data.database import User
        org = User.create(username=org_name, email=init_email, verified=True, organization=True)
        print(f"Organization {org_name} created", file=sys.stderr)

        # Create owners team for the organization
        try:
            owners_team = model.team.create_team("owners", org, "admin", "Owners of the organization")
            print(f"Created owners team for organization", file=sys.stderr)
        except Exception as e:
            print(f"Warning: Could not create owners team: {e}", file=sys.stderr)

    # Check if robot already exists
    try:
        existing_robot = model.user.lookup_robot(robot_full_name)
        print(f"Robot {robot_full_name} already exists", file=sys.stderr)
        # Get the robot's token
        robot_token = model.user.retrieve_robot_token(existing_robot)

        # Ensure robot is in owners team (may have been missed on initial creation)
        try:
            owners_team = model.team.get_organization_team(org_name, "owners")
            from data.database import TeamMember
            TeamMember.get_or_create(user=existing_robot, team=owners_team)
            print(f"Ensured robot is in owners team", file=sys.stderr)
        except Exception as e:
            print(f"Warning: Could not verify robot owners team membership: {e}", file=sys.stderr)

        print(robot_token)
    except:
        print(f"Creating robot {robot_full_name}", file=sys.stderr)
        # Create robot account - returns (robot, token) tuple
        robot_result = model.user.create_robot(robot_short_name, org, "Mirror operator robot account")
        # Extract robot and token from tuple
        if isinstance(robot_result, tuple):
            robot, robot_token = robot_result
        else:
            robot = robot_result
            robot_token = model.user.retrieve_robot_token(robot)

        # Grant robot admin access to organization - two step process
        try:
            owners_team = model.team.get_organization_team(org_name, "owners")

            # Step 1: Create team member entry
            from data.database import TeamMember
            team_member = TeamMember.create(user=robot, team=owners_team)
            print(f"Created team member entry for robot", file=sys.stderr)

            # Step 2: Set role to admin
            from data.database import TeamRole
            team_member.role = TeamRole.admin
            team_member.save()
            print(f"Set robot role to admin in owners team", file=sys.stderr)
        except Exception as e:
            print(f"Warning: Could not add robot to owners team: {e}", file=sys.stderr)

        print(robot_token)

except Exception as e:
    print(f"Error: {e}", file=sys.stderr)
    import traceback
    traceback.print_exc(file=sys.stderr)
    sys.exit(1)
`

	// Execute Python script in Quay pod
	output, err := r.execInQuayPod(ctx, architectNamespace, pythonScript)
	if err != nil {
		return "", fmt.Errorf("failed to execute robot creation script: %w", err)
	}

	token := strings.TrimSpace(output)
	if token == "" {
		return "", fmt.Errorf("robot creation script returned empty token")
	}

	logger.Info("Successfully ensured Quay robot account via Python", "org", orgName, "robot", robotShortName)
	return token, nil
}

// reconcileArtifactFileServer creates a file server deployment/service/route to serve collection bundles
// reconcileCollectionPipelineTemplate creates a reusable Pipeline template for collection workflows
func (r *DisconnectedPlatformReconciler) reconcileCollectionPipelineTemplate(ctx context.Context, platform *mirrorv1.DisconnectedPlatform) error {
	logger := log.FromContext(ctx)

	// Only reconcile in connected mode
	if platform.Spec.Mode != mirrorv1.PlatformModeConnected {
		return nil
	}

	namespace := architectNamespace
	pipelineName := "collection-pipeline-template"

	// Import pipelinev1 types
	pipeline := &unstructured.Unstructured{}
	pipeline.SetGroupVersionKind(schema.GroupVersionKind{
		Group:   "tekton.dev",
		Version: "v1",
		Kind:    "Pipeline",
	})
	pipeline.SetName(pipelineName)
	pipeline.SetNamespace(namespace)

	// Define pipeline parameters
	params := []map[string]interface{}{
		{"name": "config-map-name", "type": "string", "description": "ConfigMap containing ImageSetConfiguration"},
		{"name": "mirror-image", "type": "string", "default": r.MirrorImage},
		{"name": "working-pvc-name", "type": "string", "description": "PVC for working directory/cache"},
		{"name": "collection-name", "type": "string", "description": "Name of the CollectionPipeline resource"},
		{"name": "parent-pipeline", "type": "string", "default": "", "description": "Parent pipeline name (non-empty for update/child collections)"},
		{"name": "intermediate-registry", "type": "string", "default": "", "description": "Intermediate registry for m2m workflow (empty = local cache)"},
		{"name": "has-keyless-signing", "type": "string", "default": "false", "description": "Enable keyless signing"},
		{"name": "fulcio-url", "type": "string", "default": ""},
		{"name": "rekor-url", "type": "string", "default": ""},
		{"name": "tuf-url", "type": "string", "default": ""},
		{"name": "oidc-issuer", "type": "string", "default": ""},
		{"name": "oidc-client-id", "type": "string", "default": ""},
		{"name": "has-tpa", "type": "string", "default": "false"},
		{"name": "tpa-host", "type": "string", "default": ""},
		{"name": "tpa-oidc-issuer", "type": "string", "default": ""},
		{"name": "tpa-oidc-client-id", "type": "string", "default": ""},
		{"name": "has-s3", "type": "string", "default": "false", "description": "Enable S3 storage output"},
		{"name": "s3-bucket", "type": "string", "default": ""},
		{"name": "s3-endpoint", "type": "string", "default": ""},
		{"name": "s3-region", "type": "string", "default": ""},
		{"name": "s3-secret-name", "type": "string", "default": ""},
		{"name": "architect-frontend-image", "type": "string", "description": "Airgap Architect frontend container image"},
		{"name": "architect-backend-image", "type": "string", "description": "Airgap Architect backend container image"},
		{"name": "architect-export-enabled", "type": "string", "default": "true", "description": "Export standalone Airgap Architect images into the bundle"},
		{"name": "oc-version", "type": "string", "default": "latest", "description": "OpenShift CLI version to download"},
		{"name": "mirror-registry-version", "type": "string", "default": "latest", "description": "mirror-registry installer version"},
		{"name": "cli-tools-enabled", "type": "string", "default": "true", "description": "Include CLI tools in bundle"},
		{"name": "sbom-parallel-jobs", "type": "string", "default": "8", "description": "Number of parallel syft SBOM scans"},
		{"name": "rhcos-download-enabled", "type": "string", "default": "true", "description": "Download RHCOS boot images for ACM host inventory"},
		{"name": "rhcos-server-base-image", "type": "string", "default": "registry.access.redhat.com/ubi9/nginx-122:latest", "description": "Base image for RHCOS server container"},
		{"name": "osus-enabled", "type": "string", "default": "true", "description": "Use the operator-managed OpenShift Update Service"},
		{"name": "http-proxy", "type": "string", "default": "", "description": "HTTP proxy URL from cluster config"},
		{"name": "https-proxy", "type": "string", "default": "", "description": "HTTPS proxy URL from cluster config"},
		{"name": "no-proxy", "type": "string", "default": "", "description": "No-proxy hosts from cluster config"},
		{"name": "mirror-max-per-registry", "type": "string", "default": "6", "description": "Maximum parallel image pulls (oc-mirror --parallel-images)"},
		{"name": "mirror-retries", "type": "string", "default": "3", "description": "Number of retry attempts for failed mirror operations (oc-mirror --retry-times)"},
		{"name": "mirror-request-timeout", "type": "string", "default": "300", "description": "Timeout in seconds for mirroring an individual image (oc-mirror --image-timeout)"},
		{"name": "mirror-parallel-layers", "type": "string", "default": "5", "description": "Number of image layers mirrored in parallel (oc-mirror --parallel-layers)"},
	}

	// Define workspaces
	workspaces := []map[string]interface{}{
		{"name": "config", "description": "ImageSetConfiguration ConfigMap"},
		{"name": "pull-secret", "description": "Registry pull secret"},
		{"name": "output", "description": "Working PVC for cache and temp files"},
		{"name": "oidc-secret", "description": "OIDC client secret for keyless signing", "optional": true},
		{"name": "tpa-oidc-secret", "description": "TPA OIDC secret for SBOM upload", "optional": true},
		{"name": "cosign-key", "description": "Cosign private key", "optional": true},
		{"name": "architect-script", "description": "Airgap Architect import script ConfigMap", "optional": true},
		{"name": "cluster-ca-bundle", "description": "Cluster CA bundle for trusting internal CAs", "optional": true},
	}

	// Define pipeline results
	results := []map[string]interface{}{
		{
			"name":        "bundle-url",
			"description": "URL to the uploaded bundle in S3",
			"value":       "$(tasks.upload-to-s3.results.bundle-url)",
		},
		{
			"name":        "signature-url",
			"description": "URL to the bundle signature in S3",
			"value":       "$(tasks.upload-to-s3.results.signature-url)",
		},
		{
			"name":        "sbom-url",
			"description": "URL to view SBOMs in TPA",
			"value":       "$(tasks.upload-sbom.results.sbom-url)",
		},
	}

	// Define tasks - inject cluster CA bundle into all tasks for internal CA trust
	tasks := injectCABundleIntoTasks(r.buildPipelineTasks())

	pipelineSpec := map[string]interface{}{
		"params":     params,
		"workspaces": workspaces,
		"results":    results,
		"tasks":      tasks,
		"finally":    injectCABundleIntoTasks(r.buildPipelineFinallyTasks()),
	}

	// Marshal to JSON and back to convert []map[string]interface{} into a format unstructured can handle
	specJSON, err := json.Marshal(pipelineSpec)
	if err != nil {
		return fmt.Errorf("failed to marshal pipeline spec: %w", err)
	}

	var specMap map[string]interface{}
	if err := json.Unmarshal(specJSON, &specMap); err != nil {
		return fmt.Errorf("failed to unmarshal pipeline spec: %w", err)
	}

	specHash := sha256.Sum256(specJSON)
	desiredSpecHash := hex.EncodeToString(specHash[:])
	pipeline.SetAnnotations(map[string]string{
		"mirror.mathianasj.github.com/desired-spec-hash": desiredSpecHash,
	})
	pipeline.Object["spec"] = specMap

	if err := ctrl.SetControllerReference(platform, pipeline, r.Scheme); err != nil {
		return fmt.Errorf("failed to set owner reference on pipeline: %w", err)
	}

	// Create or update Pipeline
	existing := &unstructured.Unstructured{}
	existing.SetGroupVersionKind(pipeline.GroupVersionKind())
	if err := r.Get(ctx, client.ObjectKeyFromObject(pipeline), existing); err == nil {
		if existing.GetAnnotations()["mirror.mathianasj.github.com/desired-spec-hash"] == desiredSpecHash {
			return nil
		}
		pipeline.SetResourceVersion(existing.GetResourceVersion())
		if err := r.Update(ctx, pipeline); err != nil {
			return fmt.Errorf("failed to update collection pipeline template: %w", err)
		}
		logger.Info("Updated collection pipeline template")
	} else if apierrors.IsNotFound(err) {
		if err := r.Create(ctx, pipeline); err != nil {
			return fmt.Errorf("failed to create collection pipeline template: %w", err)
		}
		logger.Info("Created collection pipeline template")
	} else {
		return err
	}

	return nil
}

func pipelineProxyEnvVars() []map[string]interface{} {
	return []map[string]interface{}{
		{"name": "HTTP_PROXY", "value": "$(params.http-proxy)"},
		{"name": "HTTPS_PROXY", "value": "$(params.https-proxy)"},
		{"name": "NO_PROXY", "value": "$(params.no-proxy)"},
		{"name": "http_proxy", "value": "$(params.http-proxy)"},
		{"name": "https_proxy", "value": "$(params.https-proxy)"},
		{"name": "no_proxy", "value": "$(params.no-proxy)"},
	}
}

func appendEnvVars(existing []map[string]interface{}, extra []map[string]interface{}) []map[string]interface{} {
	return append(existing, extra...)
}

func injectProxyAndCAIntoTask(task map[string]interface{}, needsProxy, needsCA bool) map[string]interface{} {
	if !needsProxy {
		return task
	}

	taskSpec, ok := task["taskSpec"].(map[string]interface{})
	if !ok {
		return task
	}

	steps, ok := taskSpec["steps"].([]map[string]interface{})
	if ok {
		for i, step := range steps {
			existing, _ := step["env"].([]map[string]interface{})
			steps[i]["env"] = appendEnvVars(existing, pipelineProxyEnvVars())
		}
	}

	return task
}

// buildPipelineTasks constructs the task definitions for the collection pipeline
// All tasks are defined with 'when' expressions - Tekton will skip tasks based on params
func (r *DisconnectedPlatformReconciler) buildPipelineTasks() []map[string]interface{} {
	tasks := []map[string]interface{}{
		// Task 1: dry-run (only for m2m workflow, runs after RHCOS server image is pushed so it appears in mapping.txt)
		{
			"name":     "dry-run",
			"retries":  2,
			"runAfter": []string{"build-rhcos-server"},
			"when": []map[string]interface{}{
				{"input": "$(params.intermediate-registry)", "operator": "notin", "values": []string{""}},
			},
			"taskSpec": map[string]interface{}{
				"steps": []map[string]interface{}{
					{
						"name":    "dry-run",
						"image":   "$(params.mirror-image)",
						"command": []string{"/bin/sh", "-c"},
						"args": []string{`
set -e
oc-mirror \
  --v2 \
  --config=/workspace/config/imageset-config.yaml \
  --authfile=/workspace/pull-secret/.dockerconfigjson \
  --dry-run \
  --workspace=file:///workspace/output \
  --parallel-images=$(params.mirror-max-per-registry) \
  --parallel-layers=$(params.mirror-parallel-layers) \
  --retry-times=$(params.mirror-retries) \
  --image-timeout=$(params.mirror-request-timeout)s \
  docker://$(params.intermediate-registry)
`},
					},
				},
			},
			"workspaces": []map[string]interface{}{
				{"name": "config"},
				{"name": "pull-secret"},
				{"name": "output"},
			},
		},

		// Task 2: mirror-to-intermediate (only for m2m workflow, waits for RHCOS server image if enabled)
		{
			"name":     "mirror-to-intermediate",
			"retries":  2,
			"runAfter": []string{"dry-run"},
			"when": []map[string]interface{}{
				{"input": "$(params.intermediate-registry)", "operator": "notin", "values": []string{""}},
			},
			"taskSpec": map[string]interface{}{
				"steps": []map[string]interface{}{
					{
						"name":    "mirror-to-intermediate",
						"image":   "$(params.mirror-image)",
						"command": []string{"/bin/sh", "-c"},
						"args": []string{`
set -e

MAX_RETRIES=$(params.mirror-retries)
if [ "$MAX_RETRIES" -lt 1 ]; then MAX_RETRIES=1; fi
RETRY_COUNT=0
SUCCESS=0

while [ $RETRY_COUNT -lt $MAX_RETRIES ] && [ $SUCCESS -eq 0 ]; do
  if [ $RETRY_COUNT -gt 0 ]; then
    echo "=== Retry attempt $RETRY_COUNT of $((MAX_RETRIES - 1)) ==="
    sleep 10
  fi

  OUTPUT_FILE="/tmp/oc-mirror-output-$$.log"
  oc-mirror \
    --v2 \
    --config=/workspace/config/imageset-config.yaml \
    --authfile=/workspace/pull-secret/.dockerconfigjson \
    --cache-dir=/workspace/output/.cache \
    --workspace=file:///workspace/output/workspace-to-intermediate \
    --parallel-images=$(params.mirror-max-per-registry) \
    --parallel-layers=$(params.mirror-parallel-layers) \
    --retry-times=$(params.mirror-retries) \
    --image-timeout=$(params.mirror-request-timeout)s \
    docker://$(params.intermediate-registry) 2>&1 | tee "$OUTPUT_FILE" || true

  if grep -q "✗" "$OUTPUT_FILE"; then
    echo "=== Mirror completed with errors (some images failed to mirror) ==="
    grep "✗" "$OUTPUT_FILE"
    grep "\[ERROR\]" "$OUTPUT_FILE" || true
    RETRY_COUNT=$((RETRY_COUNT + 1))
  elif grep -q "✓.*release images mirrored successfully" "$OUTPUT_FILE" || \
       grep -q "✓.*operator images mirrored successfully" "$OUTPUT_FILE" || \
       grep -q "✓.*additional images mirrored successfully" "$OUTPUT_FILE"; then
    echo "=== Mirror completed successfully (all images mirrored) ==="
    SUCCESS=1
    break
  else
    echo "=== Mirror may have failed, no success indicator found ==="
    RETRY_COUNT=$((RETRY_COUNT + 1))
  fi

  rm -f "$OUTPUT_FILE"
done

if [ $SUCCESS -eq 0 ]; then
  echo "=== Mirror failed after $MAX_RETRIES attempts ==="
  exit 1
fi

# Preserve IDMS and ITMS files for mirror-from-intermediate step
# oc-mirror will delete working-dir when it starts, so save to persistent location
IDMS_FILE="/workspace/output/workspace-to-intermediate/working-dir/cluster-resources/idms-oc-mirror.yaml"
IDMS_BACKUP="/workspace/output/idms-oc-mirror.yaml"
ITMS_FILE="/workspace/output/workspace-to-intermediate/working-dir/cluster-resources/itms-oc-mirror.yaml"
ITMS_BACKUP="/workspace/output/itms-oc-mirror.yaml"

if [ -f "$IDMS_FILE" ]; then
  echo "=== Preserving IDMS file for mirror-from-intermediate ==="
  cp "$IDMS_FILE" "$IDMS_BACKUP"
  echo "IDMS file saved to: $IDMS_BACKUP"

  # Show first few lines for debugging
  echo "IDMS preview:"
  head -30 "$IDMS_BACKUP"
else
  echo "WARNING: IDMS file not found at $IDMS_FILE"
  echo "Checking for IDMS in other locations..."
  find /workspace/output -name "idms-*.yaml" -type f 2>/dev/null | while read idms; do
    echo "Found: $idms"
    cp "$idms" "$IDMS_BACKUP"
  done
fi

if [ -f "$ITMS_FILE" ]; then
  echo "=== Preserving ITMS file for mirror-from-intermediate ==="
  cp "$ITMS_FILE" "$ITMS_BACKUP"
  echo "ITMS file saved to: $ITMS_BACKUP"

  # Show first few lines for debugging
  echo "ITMS preview:"
  head -30 "$ITMS_BACKUP"
else
  echo "WARNING: ITMS file not found at $ITMS_FILE"
fi

# Preserve updateService.yaml for reference
US_FILE="/workspace/output/workspace-to-intermediate/working-dir/cluster-resources/updateService.yaml"
US_BACKUP="/workspace/output/updateService.yaml"
if [ -f "$US_FILE" ]; then
  echo "=== Preserving updateService.yaml ==="
  cp "$US_FILE" "$US_BACKUP"
  cat "$US_BACKUP"
else
  echo "INFO: updateService.yaml not found (graph: true may not be set in ImageSetConfig)"
fi
`},
					},
				},
			},
			"workspaces": []map[string]interface{}{
				{"name": "config"},
				{"name": "pull-secret"},
				{"name": "output"},
			},
		},

		// Task 3: syft-sbom (runs after mirror-to-intermediate for m2m, or oc-mirror for local)
		{
			"name":     "syft-sbom",
			"runAfter": []string{"mirror-to-intermediate", "oc-mirror"},
			"when": []map[string]interface{}{
				{"input": "$(params.has-tpa)", "operator": "in", "values": []string{"true"}},
			},
			"taskSpec": map[string]interface{}{
				"steps": []map[string]interface{}{
					{
						"name":    "generate-sbom",
						"image":   "$(params.mirror-image)",
						"command": []string{"/bin/sh", "-c"},
						"args": []string{`
set -e
echo "=== Generating SBOM with Syft ==="

# Set up registry authentication
export HOME=/tmp
mkdir -p $HOME/.docker
cp /workspace/pull-secret/.dockerconfigjson $HOME/.docker/config.json
export DOCKER_CONFIG=$HOME/.docker

# === TPA Upload Setup ===
CLIENT_SECRET=$(cat /workspace/tpa-oidc-secret/clientSecret)
TOKEN_FILE=$(mktemp)
echo "0" > "${TOKEN_FILE}.time"

refresh_tpa_token() {
  local now=$(date +%s)
  local last=$(cat "${TOKEN_FILE}.time" 2>/dev/null || echo 0)
  if [ $((now - last)) -lt 240 ]; then
    TPA_TOKEN=$(cat "$TOKEN_FILE" 2>/dev/null)
    return
  fi
  local lockdir="${TOKEN_FILE}.lock"
  if mkdir "$lockdir" 2>/dev/null; then
    trap 'rmdir "$lockdir" 2>/dev/null' RETURN
    last=$(cat "${TOKEN_FILE}.time" 2>/dev/null || echo 0)
    if [ $((now - last)) -lt 240 ]; then
      :
    else
      curl -s -X POST "$(params.tpa-oidc-issuer)/protocol/openid-connect/token" \
        -d "client_id=$(params.tpa-oidc-client-id)" \
        -d "client_secret=$CLIENT_SECRET" \
        -d "grant_type=client_credentials" | jq -r '.access_token' > "$TOKEN_FILE"
      date +%s > "${TOKEN_FILE}.time"
    fi
  else
    while [ -d "$lockdir" ]; do sleep 0.1; done
  fi
  TPA_TOKEN=$(cat "$TOKEN_FILE" 2>/dev/null)
}

upload_sbom_to_tpa() {
  local sbom_file="$1"
  refresh_tpa_token

  # Check if SBOM already exists in TPA by documentNamespace
  local doc_ns
  doc_ns=$(jq -r '.documentNamespace // empty' "$sbom_file" 2>/dev/null)
  if [ -n "$doc_ns" ]; then
    local check_resp check_code check_body
    check_resp=$(curl -s -w "\nHTTP_CODE:%{http_code}" \
      -H "Authorization: Bearer $TPA_TOKEN" \
      "https://$(params.tpa-host)/api/v2/sbom?q=$(printf '%s' "$doc_ns" | jq -sRr @uri)")
    check_code=$(echo "$check_resp" | grep "HTTP_CODE:" | cut -d: -f2)
    check_body=$(echo "$check_resp" | grep -v "HTTP_CODE:")
    if [ "$check_code" = "200" ]; then
      local exists
      exists=$(echo "$check_body" | jq '.items | length // 0')
      if [ "$exists" -gt 0 ] 2>/dev/null; then
        echo "    -> Already exists in TPA, skipping upload"
        return 0
      fi
    fi
  fi

  local max_attempts=3
  local attempt=1
  while [ "$attempt" -le "$max_attempts" ]; do
    local response
    response=$(curl -s -w "\nHTTP_CODE:%{http_code}" --max-time 120 -X POST \
      -H "Authorization: Bearer $TPA_TOKEN" \
      -H "Content-Type: application/json" \
      -d @"$sbom_file" \
      "https://$(params.tpa-host)/api/v2/sbom")
    local http_code body
    http_code=$(echo "$response" | grep "HTTP_CODE:" | cut -d: -f2)
    body=$(echo "$response" | grep -v "HTTP_CODE:")
    if [ "$http_code" = "200" ] || [ "$http_code" = "201" ]; then
      echo "    -> Uploaded to TPA"
      return 0
    elif [ "$http_code" = "409" ]; then
      echo "    -> Already exists in TPA (HTTP 409), skipping"
      return 0
    elif [ "$attempt" -lt "$max_attempts" ]; then
      local wait_secs=$(( attempt * 15 ))
      echo "    -> TPA upload failed (HTTP $http_code, attempt $attempt/$max_attempts), retrying in ${wait_secs}s..."
      sleep "$wait_secs"
      refresh_tpa_token
      attempt=$(( attempt + 1 ))
    else
      echo "    -> TPA upload failed after $max_attempts attempts (HTTP $http_code): $body"
      return 1
    fi
  done
}

# Post-process SBOM to set upstream source name and add intermediate destination annotation
postprocess_sbom() {
  local sbom_file="$1"
  local source_ref="$2"
  local dest_ref="$3"
  local src_no_proto="${source_ref#docker://}"
  local src_repo="${src_no_proto%%@*}"
  jq --arg src "$src_no_proto" --arg srcRepo "$src_repo" --arg dest "$dest_ref" --arg ts "$(date -u +%Y-%m-%dT%H:%M:%SZ)" '
    .name = $srcRepo |
    .documentNamespace = "https://mirror-operator/sboms/\($src)" |
    .annotations = ((.annotations // []) + [{
      "annotationDate": $ts,
      "annotationType": "OTHER",
      "annotator": "Tool: mirror-operator-collection-pipeline",
      "comment": "Mirrored to: \($dest)"
    }]) |
    if (.packages | length) > 0 then
      .packages[0].name = $srcRepo |
      .packages[0].externalRefs = ([
        .packages[0].externalRefs[]? |
        if .referenceType == "purl" then
          . as $orig |
          (.referenceLocator | ltrimstr("pkg:oci/") | index("@")) as $at |
          if $at then
            {referenceCategory: "PACKAGE-MANAGER", referenceType: "purl",
             referenceLocator: ("pkg:oci/" + $srcRepo + (.referenceLocator | ltrimstr("pkg:oci/")[$at:]))},
            {referenceCategory: "OTHER", referenceType: "purl",
             referenceLocator: $orig.referenceLocator,
             comment: "intermediate-registry-ref"}
          else . end
        else . end
      ])
    else . end
  ' "$sbom_file" > "${sbom_file}.tmp" && mv "${sbom_file}.tmp" "$sbom_file"
}

refresh_tpa_token
uploaded_tpa=0

MAPPING_FILE="/workspace/output/working-dir/dry-run/mapping.txt"
if [ ! -f "$MAPPING_FILE" ]; then
  MAPPING_FILE=$(find /workspace/output/working-dir -name "mapping.txt" -type f 2>/dev/null | head -1)
fi

if [ -z "$MAPPING_FILE" ] || [ ! -f "$MAPPING_FILE" ]; then
  echo "No mapping.txt found, skipping SBOM generation"
  mkdir -p /workspace/output/sboms
  exit 0
fi

echo "Found mapping file: $MAPPING_FILE"
image_count=$(grep -c -v '^#' "$MAPPING_FILE" || echo 0)
echo "Total images: $image_count"

# Create SBOM cache and output directories
SBOM_CACHE_DIR="/workspace/output/sbom-cache"
mkdir -p "$SBOM_CACHE_DIR"
mkdir -p /workspace/output/sboms

# Determine if scanning from intermediate registry or local cache
if [ -n "$(params.intermediate-registry)" ]; then
  echo "Scanning from intermediate registry: $(params.intermediate-registry)"
  SCAN_FROM_REGISTRY="$(params.intermediate-registry)"
else
  echo "Scanning from local cache"
  SCAN_FROM_REGISTRY=""
fi

# Parallel SBOM generation
MAX_JOBS=$(params.sbom-parallel-jobs)
COUNTER_DIR=$(mktemp -d)
echo 0 > "$COUNTER_DIR/cached"
echo 0 > "$COUNTER_DIR/scanned"
echo 0 > "$COUNTER_DIR/uploaded_tpa"
echo 0 > "$COUNTER_DIR/current"

process_image() {
  local source="$1"
  local dest="$2"
  local image_count="$3"

  local idx
  idx=$(( $(cat "$COUNTER_DIR/current") + 1 ))
  echo "$idx" > "$COUNTER_DIR/current"

  local dest_no_proto="${dest#docker://}"

  # Extract digest for cache lookup
  local DIGEST
  DIGEST=$(echo "$dest" | grep -oP 'sha256:[a-f0-9]+' || echo "")
  if [ -z "$DIGEST" ]; then
    DIGEST=$(echo "$source" | grep -oP 'sha256:[a-f0-9]+' || echo "")
  fi

  local SAFE_NAME
  SAFE_NAME=$(echo -n "$dest_no_proto" | sha256sum | cut -d' ' -f1)
  local OUTPUT_FILE="/workspace/output/sboms/${SAFE_NAME}.spdx.json"

  # Check cache first if we have a digest
  if [ -n "$DIGEST" ]; then
    local CACHE_FILE="$SBOM_CACHE_DIR/$(echo "$DIGEST" | tr ':' '_').json"
    if [ -f "$CACHE_FILE" ]; then
      cp "$CACHE_FILE" "$OUTPUT_FILE"
      local fixed_source="${source//localhost:55000/$SCAN_FROM_REGISTRY}"
      local fixed_dest="${dest_no_proto//localhost:55000/$SCAN_FROM_REGISTRY}"
      postprocess_sbom "$OUTPUT_FILE" "$fixed_source" "$fixed_dest"
      local pkg_count
      pkg_count=$(jq '.packages | length // 0' "$OUTPUT_FILE" 2>/dev/null || echo 0)
      echo "  [$idx/$image_count] Cached: $fixed_dest ($pkg_count packages)"
      echo $(( $(cat "$COUNTER_DIR/cached") + 1 )) > "$COUNTER_DIR/cached"
      if upload_sbom_to_tpa "$OUTPUT_FILE"; then
        echo $(( $(cat "$COUNTER_DIR/uploaded_tpa") + 1 )) > "$COUNTER_DIR/uploaded_tpa"
      fi
      return
    fi
  fi

  # Check TPA before scanning to avoid slow syft scan for existing SBOMs
  local fixed_source_pre="${source//localhost:55000/$SCAN_FROM_REGISTRY}"
  local src_no_proto_pre="${fixed_source_pre#docker://}"
  local doc_ns_pre="https://mirror-operator/sboms/${src_no_proto_pre}"
  refresh_tpa_token
  local tpa_check_resp tpa_check_code tpa_check_body
  tpa_check_resp=$(curl -s -w "\nHTTP_CODE:%{http_code}" \
    -H "Authorization: Bearer $TPA_TOKEN" \
    "https://$(params.tpa-host)/api/v2/sbom?q=$(printf '%s' "$doc_ns_pre" | jq -sRr @uri)" 2>/dev/null)
  tpa_check_code=$(echo "$tpa_check_resp" | grep "HTTP_CODE:" | cut -d: -f2)
  tpa_check_body=$(echo "$tpa_check_resp" | grep -v "HTTP_CODE:")
  if [ "$tpa_check_code" = "200" ]; then
    local tpa_exists
    tpa_exists=$(echo "$tpa_check_body" | jq '.items | length // 0' 2>/dev/null)
    if [ "$tpa_exists" -gt 0 ] 2>/dev/null; then
      local fixed_dest_pre="${dest_no_proto//localhost:55000/$SCAN_FROM_REGISTRY}"
      echo "  [$idx/$image_count] TPA exists: $fixed_dest_pre"
      echo $(( $(cat "$COUNTER_DIR/cached") + 1 )) > "$COUNTER_DIR/cached"
      return
    fi
  fi

  # Scan image
  local IMAGE
  if [ -n "$SCAN_FROM_REGISTRY" ]; then
    IMAGE="registry:${dest_no_proto//localhost:55000/$SCAN_FROM_REGISTRY}"
  else
    if [ -z "$DIGEST" ]; then
      echo "  [$idx/$image_count] Skipping (no digest): $source"
      return
    fi
    IMAGE="/workspace/output/.cache/blobs/sha256/${DIGEST#sha256:}"
  fi

  echo "  [$idx/$image_count] Scanning: $dest_no_proto"
  if syft "$IMAGE" -o spdx-json="$OUTPUT_FILE" --select-catalogers "-file-metadata-cataloger,-file-digest-cataloger,-file-content-cataloger" 2>/dev/null; then
    echo $(( $(cat "$COUNTER_DIR/scanned") + 1 )) > "$COUNTER_DIR/scanned"
    local fixed_source="${source//localhost:55000/$SCAN_FROM_REGISTRY}"
    local fixed_dest="${dest_no_proto//localhost:55000/$SCAN_FROM_REGISTRY}"
    postprocess_sbom "$OUTPUT_FILE" "$fixed_source" "$fixed_dest"
    if [ -n "$DIGEST" ]; then
      cp "$OUTPUT_FILE" "$SBOM_CACHE_DIR/$(echo "$DIGEST" | tr ':' '_').json"
    fi
    if upload_sbom_to_tpa "$OUTPUT_FILE"; then
      echo $(( $(cat "$COUNTER_DIR/uploaded_tpa") + 1 )) > "$COUNTER_DIR/uploaded_tpa"
    fi
  else
    echo "    Failed to scan: $dest_no_proto"
  fi
}

export -f process_image postprocess_sbom upload_sbom_to_tpa refresh_tpa_token
export SBOM_CACHE_DIR SCAN_FROM_REGISTRY COUNTER_DIR TOKEN_FILE CLIENT_SECRET

active_jobs=0
while IFS='=' read -r source dest; do
  [ -z "$source" ] || [[ "$source" =~ ^# ]] && continue

  process_image "$source" "$dest" "$image_count" &
  active_jobs=$((active_jobs + 1))

  if [ "$active_jobs" -ge "$MAX_JOBS" ]; then
    wait -n 2>/dev/null || wait
    active_jobs=$((active_jobs - 1))
  fi
done < "$MAPPING_FILE"
wait

cached=$(cat "$COUNTER_DIR/cached")
scanned=$(cat "$COUNTER_DIR/scanned")
uploaded_tpa=$(cat "$COUNTER_DIR/uploaded_tpa")
rm -rf "$COUNTER_DIR"
rm -f "$TOKEN_FILE" "${TOKEN_FILE}.time" "${TOKEN_FILE}.lock"

echo "=== SBOM generation complete ==="
echo "Total: $image_count | Cached: $cached | Scanned: $scanned | Uploaded to TPA: $uploaded_tpa"
ls -lh /workspace/output/sboms/ | head -20
`},
						"env": []map[string]interface{}{
							{"name": "INTERMEDIATE_REGISTRY", "value": "$(params.intermediate-registry)"},
							{"name": "SYFT_CACHE_DIR", "value": "/workspace/output/syft-cache"},
						},
					},
				},
			},
			"workspaces": []map[string]interface{}{
				{"name": "output"},
				{"name": "pull-secret"},
				{"name": "tpa-oidc-secret"},
			},
		},

		// Task 4: sign-images (only for keyless signing in m2m workflow)
		{
			"name":     "sign-images",
			"retries":  2,
			"runAfter": []string{"syft-sbom"},
			"when": []map[string]interface{}{
				{"input": "$(params.has-keyless-signing)", "operator": "in", "values": []string{"true"}},
				{"input": "$(params.intermediate-registry)", "operator": "notin", "values": []string{""}},
			},
			"taskSpec": map[string]interface{}{
				"steps": []map[string]interface{}{
					{
						"name":    "sign-images",
						"image":   "$(params.mirror-image)",
						"command": []string{"/bin/sh", "-c"},
						"args": []string{`
set -e

# Set up registry authentication
export HOME=/tmp
mkdir -p $HOME/.docker
cp /workspace/pull-secret/.dockerconfigjson $HOME/.docker/config.json
export DOCKER_CONFIG=$HOME/.docker

echo "=== Initializing TUF root ==="
cosign initialize --mirror="$(params.tuf-url)" --root="$(params.tuf-url)/root.json"

echo "=== Signing images with cosign keyless ==="

MAPPING_FILE="/workspace/output/working-dir/dry-run/mapping.txt"
if [ ! -f "$MAPPING_FILE" ]; then
  MAPPING_FILE=$(find /workspace/output/working-dir -name "mapping.txt" -type f 2>/dev/null | head -1)
fi

if [ -z "$MAPPING_FILE" ] || [ ! -f "$MAPPING_FILE" ]; then
  echo "No mapping.txt found, skipping image signing"
  exit 0
fi

# Get OIDC token
OIDC_TOKEN=$(curl -s -X POST "$(params.oidc-issuer)/protocol/openid-connect/token" \
  -d "client_id=$(params.oidc-client-id)" \
  -d "client_secret=$(cat /workspace/oidc-secret/clientSecret)" \
  -d "grant_type=client_credentials" \
  -d "audience=trusted-artifact-signer" | jq -r '.access_token')

if [ -z "$OIDC_TOKEN" ] || [ "$OIDC_TOKEN" = "null" ]; then
  echo "ERROR: Failed to get OIDC token"
  exit 1
fi

export COSIGN_EXPERIMENTAL=1

# Initialize TUF root for our private Sigstore instance
# This ensures cosign verify checks against OUR Rekor, not public Sigstore
echo "=== Initializing TUF root for private Sigstore ==="
cosign initialize --mirror="$(params.tuf-url)" --root="$(params.tuf-url)/root.json"

# Sign each image in intermediate registry
signed_count=0
skipped_count=0
failed_count=0
total_images=$(grep -c -v '^#' "$MAPPING_FILE" || echo 0)
echo "Processing $total_images images..."

while IFS='=' read -r source dest; do
  [ -z "$source" ] || [[ "$source" =~ ^# ]] && continue

  # Replace localhost:55000 with intermediate registry in dest path
  dest_no_proto="${dest#docker://}"
  image_ref="${dest_no_proto//localhost:55000/\$(params.intermediate-registry)}"

  # Check if image is already signed BY OUR PRIVATE SIGSTORE INSTANCE
  # We must verify against OUR Rekor, not upstream public Sigstore
  # This prevents skipping images that only have upstream Red Hat signatures
  if cosign verify \
    --rekor-url=$(params.rekor-url) \
    --certificate-oidc-issuer=$(params.oidc-issuer) \
    --certificate-identity-regexp=".*" \
    "$image_ref" >/dev/null 2>&1; then
    echo "  ✓ Already signed by our Sigstore: $image_ref (skipping)"
    skipped_count=$((skipped_count + 1))
    continue
  fi

  echo "  Signing $image_ref"
  if cosign sign \
    --fulcio-url=$(params.fulcio-url) \
    --rekor-url=$(params.rekor-url) \
    --oidc-issuer=$(params.oidc-issuer) \
    --identity-token="$OIDC_TOKEN" \
    --yes \
    "$image_ref"; then
    signed_count=$((signed_count + 1))
  else
    echo "  ✗ Failed to sign $image_ref"
    failed_count=$((failed_count + 1))
  fi
done < "$MAPPING_FILE"

echo ""
echo "=== Image signing complete ==="
echo "Total: $total_images | Signed: $signed_count | Already signed: $skipped_count | Failed: $failed_count"

if [ "$signed_count" -eq 0 ] && [ "$skipped_count" -eq 0 ] && [ "$total_images" -gt 0 ]; then
  echo "ERROR: All images failed to sign"
  exit 1
fi
`},
						"env": []map[string]interface{}{
							{"name": "COSIGN_EXPERIMENTAL", "value": "1"},
						},
					},
				},
			},
			"workspaces": []map[string]interface{}{
				{"name": "output"},
				{"name": "oidc-secret"},
				{"name": "pull-secret"},
			},
		},

		// Task 5: oc-mirror (local cache workflow - no intermediate registry)
		{
			"name":    "oc-mirror",
			"retries": 2,
			"when": []map[string]interface{}{
				{"input": "$(params.intermediate-registry)", "operator": "in", "values": []string{""}},
			},
			"taskSpec": map[string]interface{}{
				"steps": []map[string]interface{}{
					{
						"name":    "oc-mirror",
						"image":   "$(params.mirror-image)",
						"command": []string{"/bin/sh", "-c"},
						"args": []string{`
set -e

# Preserve parent tars so oc-mirror doesn't overwrite them
if [ -n "$(params.parent-pipeline)" ]; then
  EXISTING_TARS=$(ls -1 /workspace/output/mirror_*.tar 2>/dev/null || true)
  if [ -n "$EXISTING_TARS" ]; then
    mkdir -p /workspace/output/parent-archives
    echo "Moving parent tars to parent-archives/ before oc-mirror run:"
    for f in /workspace/output/mirror_*.tar; do
      echo "  $(basename $f)"
      mv "$f" /workspace/output/parent-archives/
    done
  fi
fi

touch /workspace/output/.mirror-marker

# Snapshot cache for rollback on failure
echo "=== Creating cache snapshot for rollback ==="
rm -rf /workspace/output/.cache-snapshot
mkdir -p /workspace/output/.cache-snapshot
if [ -d /workspace/output/.oc-mirror ]; then
  cp -al /workspace/output/.oc-mirror /workspace/output/.cache-snapshot/.oc-mirror
fi
if [ -d /workspace/output/.cache ]; then
  cp -al /workspace/output/.cache /workspace/output/.cache-snapshot/.cache
fi
echo "Cache snapshot created (hardlinks, minimal extra space)"

# Force graph-image re-inclusion in every bundle
# Clear cached graph-image so oc-mirror treats it as new content
echo "=== Clearing graph-image from cache to force inclusion in bundle ==="
find /workspace/output -path "*graph-image*" \
  -not -path "*/mirror_*.tar" \
  -not -path "*/parent-archives/*" \
  -exec rm -rf {} + 2>/dev/null || true

oc-mirror \
  --v2 \
  --config=/workspace/config/imageset-config.yaml \
  --authfile=/workspace/pull-secret/.dockerconfigjson \
  --workspace=file:///workspace/output \
  --parallel-images=$(params.mirror-max-per-registry) \
  --parallel-layers=$(params.mirror-parallel-layers) \
  --retry-times=$(params.mirror-retries) \
  --image-timeout=$(params.mirror-request-timeout)s
`},
					},
				},
			},
			"workspaces": []map[string]interface{}{
				{"name": "config"},
				{"name": "pull-secret"},
				{"name": "output"},
			},
		},

		// Task 6: mirror-from-intermediate (pull from intermediate to disk with signatures)
		{
			"name":     "mirror-from-intermediate",
			"retries":  2,
			"runAfter": []string{"sign-images"},
			"when": []map[string]interface{}{
				{"input": "$(params.intermediate-registry)", "operator": "notin", "values": []string{""}},
			},
			"taskSpec": map[string]interface{}{
				"steps": []map[string]interface{}{
					{
						"name":    "mirror-from-intermediate",
						"image":   "$(params.mirror-image)",
						"command": []string{"/bin/sh", "-c"},
						"env": []map[string]interface{}{
							// Set TMPDIR to workspace to avoid using small ephemeral storage
							{"name": "TMPDIR", "value": "/workspace/output/tmp"},
							// Set HOME to workspace (oc-mirror defaults cache-dir to $HOME)
							{"name": "HOME", "value": "/workspace/output"},
							// Configure container storage to use workspace
							{"name": "CONTAINERS_STORAGE_CONF", "value": "/workspace/output/storage.conf"},
						},
						"args": []string{`
set -e
echo "=== Mirroring FROM intermediate registry TO disk ==="

# Preserve parent tars so oc-mirror doesn't overwrite them
if [ -n "$(params.parent-pipeline)" ]; then
  EXISTING_TARS=$(ls -1 /workspace/output/mirror_*.tar 2>/dev/null || true)
  if [ -n "$EXISTING_TARS" ]; then
    mkdir -p /workspace/output/parent-archives
    echo "Moving parent tars to parent-archives/ before oc-mirror run:"
    for f in /workspace/output/mirror_*.tar; do
      echo "  $(basename $f)"
      mv "$f" /workspace/output/parent-archives/
    done
  fi
fi

touch /workspace/output/.mirror-marker

# Setup temp and cache directories on PVC (not ephemeral storage)
mkdir -p /workspace/output/tmp
mkdir -p /workspace/output/.oc-mirror/.cache
export TMPDIR=/workspace/output/tmp
export HOME=/workspace/output

# Snapshot cache for rollback on failure
echo "=== Creating cache snapshot for rollback ==="
rm -rf /workspace/output/.cache-snapshot
mkdir -p /workspace/output/.cache-snapshot
if [ -d /workspace/output/.oc-mirror ]; then
  cp -al /workspace/output/.oc-mirror /workspace/output/.cache-snapshot/.oc-mirror
fi
if [ -d /workspace/output/.cache ]; then
  cp -al /workspace/output/.cache /workspace/output/.cache-snapshot/.cache
fi
echo "Cache snapshot created (hardlinks, minimal extra space)"

# Force graph-image re-inclusion in every bundle
# Clear cached graph-image so oc-mirror treats it as new content
echo "=== Clearing graph-image from cache to force inclusion in bundle ==="
find /workspace/output -path "*graph-image*" \
  -not -path "*/mirror_*.tar" \
  -not -path "*/parent-archives/*" \
  -exec rm -rf {} + 2>/dev/null || true

# Clear stale registries config from previous steps (e.g. mirror-to-intermediate)
rm -rf /workspace/output/.config/containers/registries.conf.d
rm -f /workspace/output/.config/containers/registries.conf
rm -rf /workspace/output/tmp/containers

# Configure container storage to use workspace instead of /tmp or /var/tmp
# This ensures the localhost:55000 internal registry uses the PVC
mkdir -p /workspace/output/containers
cat > /workspace/output/storage.conf <<STORAGE_EOF
[storage]
  driver = "overlay"
  graphroot = "/workspace/output/containers/storage"
  runroot = "/workspace/output/containers/run"

[storage.options]
  additionalimagestores = []

[storage.options.overlay]
  mountopt = "nodev,metacopy=on"
STORAGE_EOF

export CONTAINERS_STORAGE_CONF=/workspace/output/storage.conf

echo "=== Container storage configured ==="
echo "Storage root: /workspace/output/containers/storage"
echo "Temp directory: $TMPDIR"
echo "Cache directory: $HOME/.oc-mirror/.cache"
df -h /workspace/output

# Generate registries.conf from IDMS/ITMS files created by mirror-to-intermediate
# This ensures we use the ACTUAL paths that oc-mirror created
echo "=== Generating registries.conf from IDMS + ITMS ==="

IDMS_FILE="/workspace/output/idms-oc-mirror.yaml"

if [ ! -f "$IDMS_FILE" ]; then
  echo "ERROR: IDMS file not found at $IDMS_FILE"
  echo "This file should have been saved by the mirror-to-intermediate step"
  find /workspace/output -name "idms-*.yaml" -type f 2>/dev/null || echo "No IDMS files found"
  exit 1
fi

echo "Found IDMS file: $IDMS_FILE"
echo ""
echo "=== IDMS File Content ==="
cat "$IDMS_FILE"
echo "=== End IDMS Content ==="
echo ""

mkdir -p /workspace/output/tmp/containers

CONF_FILE="/workspace/output/tmp/containers/registries.conf"
INTERMEDIATE_REGISTRY="$(params.intermediate-registry)"
INTERMEDIATE_HOST=$(echo "$INTERMEDIATE_REGISTRY" | cut -d/ -f1)

# Write header
echo "# Generated from IDMS/ITMS files created by oc-mirror" > "$CONF_FILE"

# parse_yaml_mirrors: extract source->mirror pairs from IDMS/ITMS YAML
# Handles multi-document YAML and alternating mirror/source pairs
parse_yaml_mirrors() {
  local file="$1"
  local current_mirror=""
  while IFS= read -r line; do
    case "$line" in
      *"- mirrors:"*)
        current_mirror=""
        ;;
      "    - "*)
        current_mirror=$(echo "$line" | sed 's/^[[:space:]]*- //')
        ;;
      *"source: "*)
        local source=$(echo "$line" | sed 's/^[[:space:]]*source:[[:space:]]*//')
        if [ -n "$current_mirror" ] && [ -n "$source" ]; then
          # Skip self-references to the intermediate registry
          case "$source" in *"$INTERMEDIATE_HOST"*) current_mirror="" ; continue ;; esac
          echo "$source	$current_mirror"
        fi
        current_mirror=""
        ;;
    esac
  done < "$file"
}

# Parse IDMS and generate registries.conf entries (deduplicated)
parse_yaml_mirrors "$IDMS_FILE" | awk -F'\t' '!seen[$1]++' | while IFS='	' read -r source mirror; do
  printf '\n[[registry]]\nlocation="%s"\nblocked = true\n[[registry.mirror]]\nlocation="%s"\n' "$source" "$mirror" >> "$CONF_FILE"
done

# Parse ITMS if present
ITMS_FILE="/workspace/output/itms-oc-mirror.yaml"
if [ -f "$ITMS_FILE" ]; then
  echo ""
  echo "=== ITMS File Content ==="
  cat "$ITMS_FILE"
  echo "=== End ITMS Content ==="
  echo ""

  parse_yaml_mirrors "$ITMS_FILE" | awk -F'\t' '!seen[$1]++' | while IFS='	' read -r source mirror; do
    printf '\n[[registry]]\nlocation="%s"\nblocked = true\n[[registry.mirror]]\nlocation="%s"\n' "$source" "$mirror" >> "$CONF_FILE"
    # For plain Docker Hub namespace sources (no dots = not a real registry hostname,
    # e.g. "amazon", "mathianasj"), also add a docker.io/<namespace> prefix entry.
    # oc-mirror normalizes "amazon/aws-cli:latest" to "docker.io/amazon/aws-cli:latest"
    # before consulting registries.conf, so the bare "amazon" entry above is never matched.
    # The docker.io/<namespace> entry is more specific than the broad docker.io fallback
    # and redirects docker.io/amazon/aws-cli:latest -> mirror/aws-cli:latest (the actual
    # flattened path where oc-mirror stored the image during mirror-to-intermediate).
    if ! echo "$source" | grep -qE '[.]'; then
      printf '\n[[registry]]\nlocation="docker.io/%s"\n[[registry.mirror]]\nlocation="%s"\n' "$source" "$mirror" >> "$CONF_FILE"
    fi
  done
  echo "Added ITMS-based tag mirrors to registries.conf"
else
  echo "No ITMS file found"
fi

# Block CDN access that Quay might redirect to
printf '\n# Block CDN access\n' >> "$CONF_FILE"
for cdn in cdn01.quay.io cdn02.quay.io cdn03.quay.io; do
  printf '\n[[registry]]\nlocation="%s"\nblocked = true\n' "$cdn" >> "$CONF_FILE"
done

# Top-level fallback mirrors for upstream registries blocked in /etc/hosts
printf '\n# Top-level fallback mirrors\n' >> "$CONF_FILE"
for upstream in registry.redhat.io registry.access.redhat.com quay.io docker.io registry-1.docker.io; do
  printf '\n[[registry]]\nlocation="%s"\nblocked = true\n[[registry.mirror]]\nlocation="%s"\n' "$upstream" "$INTERMEDIATE_REGISTRY" >> "$CONF_FILE"
done
for blocked in gcr.io ghcr.io; do
  printf '\n[[registry]]\nlocation="%s"\nblocked = true\n' "$blocked" >> "$CONF_FILE"
done

echo "=== Generated registries.conf from IDMS + ITMS ==="
cat /workspace/output/tmp/containers/registries.conf

# Use standard mirror-to-disk workflow with registries.conf redirection
# oc-mirror will pull from intermediate registry instead of internet
export CONTAINERS_REGISTRIES_CONF=/workspace/output/tmp/containers/registries.conf

# Also block network access to common upstream hosts via /etc/hosts
# This provides defense-in-depth if registries.conf is bypassed
cat >> /etc/hosts <<HOSTS_EOF
# Block upstream registries - force use of intermediate registry only
127.0.0.1 registry.redhat.io
127.0.0.1 quay.io
127.0.0.1 registry.access.redhat.com
127.0.0.1 cdn01.quay.io
127.0.0.1 cdn02.quay.io
127.0.0.1 cdn03.quay.io
127.0.0.1 docker.io
127.0.0.1 registry-1.docker.io
127.0.0.1 api.openshift.com
HOSTS_EOF

echo "=== Blocked upstream registries in /etc/hosts ==="
grep -E "(registry.redhat.io|quay.io|cdn.*quay.io)" /etc/hosts

# Verify intermediate registry is accessible before starting mirror
echo ""
echo "=== Verifying intermediate registry access ==="
REGISTRY_HOST=$(echo "$(params.intermediate-registry)" | cut -d'/' -f1)
HTTPS_CODE=$(curl -k -s -o /dev/null -w "%%{http_code}" "https://${REGISTRY_HOST}/v2/" 2>/dev/null || true)
HTTP_CODE=$(curl -k -s -o /dev/null -w "%%{http_code}" "http://${REGISTRY_HOST}/v2/" 2>/dev/null || true)
if [ "$HTTPS_CODE" = "000" ] && [ "$HTTP_CODE" = "000" ]; then
  echo "ERROR: Cannot reach intermediate registry: ${REGISTRY_HOST}"
  echo "Ensure the registry is accessible from this pod and contains mirrored content"
  exit 1
fi
echo "✓ Intermediate registry is accessible (${REGISTRY_HOST})"

# List available repositories (helps debug missing content)
echo ""
echo "=== Checking intermediate registry content ==="
if curl -f -k -s --user "$(cat /workspace/pull-secret/.dockerconfigjson | jq -r '.auths["'"${REGISTRY_HOST}"'"].auth' | base64 -d)" \
  "https://${REGISTRY_HOST}/v2/_catalog?n=10" 2>/dev/null | jq -r '.repositories[]?' | head -5; then
  echo "✓ Found repositories in intermediate registry"
else
  echo "⚠ Warning: Could not list repositories (may need authentication or different endpoint)"
fi

echo ""
echo "=== Starting mirror from intermediate registry ==="
echo "Source: $(params.intermediate-registry)"
echo "Destination: file:///workspace/output"
echo "Upstream access: BLOCKED (registries.conf + /etc/hosts)"

# Discover OSUS graph URL from the operator-managed UpdateService CR
# oc-mirror v2 uses UPDATE_URL_OVERRIDE to query a local OSUS instance
TOKEN=$(cat /var/run/secrets/kubernetes.io/serviceaccount/token)
API_SERVER="https://kubernetes.default.svc"
CA_CERT="/var/run/secrets/kubernetes.io/serviceaccount/ca.crt"

US_API="$API_SERVER/apis/updateservice.operator.openshift.io/v1/namespaces/openshift-update-service/updateservices/update-service-oc-mirror"

if [ "$(params.osus-enabled)" = "true" ]; then
  echo "=== Waiting for OSUS to be ready ==="
  OSUS_READY=0
  for i in $(seq 1 60); do
    POLICY_URI=$(curl -sf --cacert "$CA_CERT" -H "Authorization: Bearer $TOKEN" \
      "$US_API" 2>/dev/null | jq -r '.status.policyEngineURI // empty' 2>/dev/null)
    if [ -n "$POLICY_URI" ]; then
      export UPDATE_URL_OVERRIDE="${POLICY_URI}/api/upgrades_info/v1/graph"
      echo "✓ OSUS ready: UPDATE_URL_OVERRIDE=$UPDATE_URL_OVERRIDE"
      OSUS_READY=1
      break
    fi
    echo "  Waiting for OSUS policy engine... (attempt $i/60)"
    sleep 10
  done

  if [ "$OSUS_READY" -eq 0 ]; then
    echo "WARNING: OSUS not ready after 10 minutes - graph: true in ImageSetConfig may fail"
  fi
else
  echo "OSUS disabled; using graph content mirrored by oc-mirror"
fi
echo ""

# Run oc-mirror with verbose output and clear error handling
if ! oc-mirror \
  --v2 \
  --config=/workspace/config/imageset-config.yaml \
  --authfile=/workspace/pull-secret/.dockerconfigjson \
  --cache-dir=/workspace/output/.oc-mirror/.cache \
  --parallel-images=$(params.mirror-max-per-registry) \
  --parallel-layers=$(params.mirror-parallel-layers) \
  --retry-times=$(params.mirror-retries) \
  --image-timeout=$(params.mirror-request-timeout)s \
  file:///workspace/output; then

  echo ""
  echo "=== Mirror from intermediate FAILED ==="
  echo ""
  echo "Common causes:"
  echo "  1. Content not present in intermediate registry ($(params.intermediate-registry))"
  echo "  2. Authentication failed (check pull secret)"
  echo "  3. Network connectivity issues to intermediate registry"
  echo "  4. Intermediate registry is proxying/redirecting to blocked upstream CDNs"
  echo ""
  echo "Check that the intermediate registry has been populated with:"
  echo "  oc-mirror --v2 --config=imageset.yaml docker://$(params.intermediate-registry)/mirror"
  echo ""
  exit 1
fi

echo ""
echo "=== Mirror from intermediate complete ==="
`},
					},
				},
			},
			"workspaces": []map[string]interface{}{
				{"name": "config"},
				{"name": "output"},
				{"name": "pull-secret"},
			},
		},

		// Task 7: sign-bundles (sign the complete repackaged bundle)
		{
			"name":     "sign-bundles",
			"runAfter": []string{"create-bundle-sbom"},
			"when": []map[string]interface{}{
				{"input": "$(params.has-keyless-signing)", "operator": "in", "values": []string{"true"}},
			},
			"taskSpec": map[string]interface{}{
				"steps": []map[string]interface{}{
					{
						"name":    "sign-bundles",
						"image":   "$(params.mirror-image)",
						"command": []string{"/bin/sh", "-c"},
						"args": []string{`
set -e
echo "=== Initializing TUF root ==="
cosign initialize --mirror="$(params.tuf-url)" --root="$(params.tuf-url)/root.json"

echo "=== Signing tar bundles with cosign ==="

export COSIGN_EXPERIMENTAL=1

# Timeout budget covers large-payload hashing (~390 GiB) plus Rekor upload latency.
# SIGN-004: increased from 600s; must match COSIGN_TIMEOUT below.
export COSIGN_TIMEOUT=3600

fetch_oidc_token() {
  curl -s -X POST "$(params.oidc-issuer)/protocol/openid-connect/token" \
    -d "client_id=$(params.oidc-client-id)" \
    -d "client_secret=$(cat /workspace/oidc-secret/clientSecret)" \
    -d "grant_type=client_credentials" \
    -d "audience=trusted-artifact-signer" | jq -r '.access_token'
}

sign_file() {
  local filepath="$1"
  local max_retries=3
  local attempt=0
  echo "Signing $filepath ($(du -h "$filepath" | cut -f1))"
  while [ $attempt -lt $max_retries ]; do
    attempt=$((attempt + 1))
    local token
    token=$(fetch_oidc_token)
    if [ -z "$token" ] || [ "$token" = "null" ]; then
      echo "  OIDC token fetch failed (attempt $attempt/$max_retries)"
      sleep 10
      continue
    fi
    # SIGN-001/002: use --output-signature so only the base64 sig goes to file;
    # route stderr to a temp file so diagnostics never contaminate the .sig artifact.
    local cosign_stderr
    cosign_stderr=$(mktemp)
    rm -f "${filepath}.sig" "${filepath}.bundle"
    if cosign sign-blob \
      --fulcio-url=$(params.fulcio-url) \
      --rekor-url=$(params.rekor-url) \
      --oidc-issuer=$(params.oidc-issuer) \
      --identity-token="$token" \
      --yes \
      --timeout=3600s \
      --bundle="${filepath}.bundle" \
      --output-signature="${filepath}.sig" \
      "$filepath" 2>"$cosign_stderr"; then
      rm -f "$cosign_stderr"
      echo "  ✓ Signed successfully"
      return 0
    fi
    cat "$cosign_stderr" >&2
    rm -f "$cosign_stderr" "${filepath}.sig" "${filepath}.bundle"
    echo "  Signing attempt $attempt/$max_retries failed, retrying in 10s..."
    sleep 10
  done
  echo "  Failed to sign $filepath after $max_retries attempts"
  return 1
}

# Sign small files first (fast, validates the signing pipeline works)
for tarfile in $(find /workspace/output -maxdepth 1 -name "*.tar.gz" -type f); do
  sign_file "$tarfile"
done

# Sign large tar files last (these take longest to hash)
for tarfile in $(find /workspace/output -maxdepth 1 -name "*.tar" -type f); do
  sign_file "$tarfile"
done

# Sign bundle SBOM if it exists
if [ -f /workspace/output/sboms/bundle-*.spdx.json ]; then
  for sbomfile in /workspace/output/sboms/bundle-*.spdx.json; do
    echo "Signing bundle SBOM: $(basename $sbomfile)"
    sign_file "$sbomfile"
  done
fi

echo "=== Bundle signing complete ==="
`},
					},
				},
			},
			"workspaces": []map[string]interface{}{
				{"name": "output"},
				{"name": "oidc-secret"},
			},
		},

		// Task 8: create-bundle-sbom (scan additional artifacts and create contextual SBOM for the signed bundle)
		// SIGN-006: runs before sign-bundles so the SBOM exists when signing is attempted.
		{
			"name":     "create-bundle-sbom",
			"retries":  2,
			"runAfter": []string{"repackage-bundle"},
			"when": []map[string]interface{}{
				{"input": "$(params.has-tpa)", "operator": "in", "values": []string{"true"}},
			},
			"taskSpec": map[string]interface{}{
				"steps": []map[string]interface{}{
					{
						"name":    "create-bundle-sbom",
						"image":   "$(params.mirror-image)",
						"command": []string{"/bin/sh", "-c"},
						"args": []string{`
set -e
echo "=== Creating Bundle SBOM (Full Hierarchy) ==="

# === TPA Upload Setup ===
CLIENT_SECRET=$(cat /workspace/tpa-oidc-secret/clientSecret)
TPA_TOKEN=""
TOKEN_TIME=0

refresh_tpa_token() {
  TPA_TOKEN=$(curl -s -X POST "$(params.tpa-oidc-issuer)/protocol/openid-connect/token" \
    -d "client_id=$(params.tpa-oidc-client-id)" \
    -d "client_secret=$CLIENT_SECRET" \
    -d "grant_type=client_credentials" | jq -r '.access_token')
  TOKEN_TIME=$(date +%s)
}

upload_sbom_to_tpa() {
  local sbom_file="$1"
  local now=$(date +%s)
  if [ $((now - TOKEN_TIME)) -ge 240 ]; then
    echo "  Refreshing TPA OIDC token..."
    refresh_tpa_token
  fi

  # Check if SBOM already exists in TPA by documentNamespace
  local doc_ns
  doc_ns=$(jq -r '.documentNamespace // empty' "$sbom_file" 2>/dev/null)
  if [ -n "$doc_ns" ]; then
    local check_code
    check_code=$(curl -s -o /dev/null -w "%{http_code}" \
      -H "Authorization: Bearer $TPA_TOKEN" \
      "https://$(params.tpa-host)/api/v2/sbom?q=$(printf '%s' "$doc_ns" | jq -sRr @uri)")
    if [ "$check_code" = "200" ]; then
      local exists
      exists=$(curl -s \
        -H "Authorization: Bearer $TPA_TOKEN" \
        "https://$(params.tpa-host)/api/v2/sbom?q=$(printf '%s' "$doc_ns" | jq -sRr @uri)" | jq '.items | length // 0')
      if [ "$exists" -gt 0 ] 2>/dev/null; then
        echo "  -> Already exists in TPA, skipping upload"
        return 0
      fi
    fi
  fi

  local response
  response=$(curl -s -w "\nHTTP_CODE:%{http_code}" -X POST \
    -H "Authorization: Bearer $TPA_TOKEN" \
    -H "Content-Type: application/json" \
    -d @"$sbom_file" \
    "https://$(params.tpa-host)/api/v2/sbom")
  local http_code body
  http_code=$(echo "$response" | grep "HTTP_CODE:" | cut -d: -f2)
  body=$(echo "$response" | grep -v "HTTP_CODE:")
  if [ "$http_code" = "200" ] || [ "$http_code" = "201" ]; then
    echo "  -> Uploaded to TPA"
    return 0
  elif [ "$http_code" = "409" ]; then
    echo "  -> Already exists in TPA (HTTP 409), skipping"
    return 0
  else
    echo "  -> TPA upload failed (HTTP $http_code): $body"
    return 1
  fi
}

postprocess_sbom() {
  local sbom_file="$1"
  local source_name="$2"
  jq --arg src "$source_name" --arg ts "$(date -u +%Y-%m-%dT%H:%M:%SZ)" '
    .name = $src |
    .documentNamespace = "https://mirror-operator/sboms/\($src)"
  ' "$sbom_file" > "${sbom_file}.tmp" && mv "${sbom_file}.tmp" "$sbom_file"
}

refresh_tpa_token
uploaded_tpa=0

COLLECTION_NAME="$(params.collection-name)"
mkdir -p /workspace/output/sboms

# === Scan Architect Images ===
echo "--- Scanning Architect Images ---"

if [ -f "/workspace/output/airgap-architect-frontend.tar.gz" ]; then
  echo "Scanning architect frontend image..."
  if syft docker-archive:/workspace/output/airgap-architect-frontend.tar.gz \
       -o spdx-json=/workspace/output/sboms/architect-frontend.spdx.json 2>/dev/null; then
    postprocess_sbom "/workspace/output/sboms/architect-frontend.spdx.json" "$(params.architect-frontend-image)"
    if upload_sbom_to_tpa "/workspace/output/sboms/architect-frontend.spdx.json"; then
      uploaded_tpa=$((uploaded_tpa + 1))
    fi
  else
    echo "  Failed to scan architect frontend"
  fi
else
  echo "  Architect frontend tarball not found, skipping"
fi

if [ -f "/workspace/output/airgap-architect-backend.tar.gz" ]; then
  echo "Scanning architect backend image..."
  if syft docker-archive:/workspace/output/airgap-architect-backend.tar.gz \
       -o spdx-json=/workspace/output/sboms/architect-backend.spdx.json 2>/dev/null; then
    postprocess_sbom "/workspace/output/sboms/architect-backend.spdx.json" "$(params.architect-backend-image)"
    if upload_sbom_to_tpa "/workspace/output/sboms/architect-backend.spdx.json"; then
      uploaded_tpa=$((uploaded_tpa + 1))
    fi
  else
    echo "  Failed to scan architect backend"
  fi
else
  echo "  Architect backend tarball not found, skipping"
fi

# === Scan CLI Tools (conditional) ===
if [ "$(params.cli-tools-enabled)" = "true" ] && [ -d "/workspace/output/cli-tools" ]; then
  echo "--- Scanning CLI Tools ---"

  scan_cli_tool() {
    local tarball="$1"
    local sbom_name="$2"
    local display_name="$3"
    if [ -f "$tarball" ]; then
      echo "Scanning $display_name..."
      if syft file:"$tarball" \
           -o spdx-json="/workspace/output/sboms/${sbom_name}.spdx.json" 2>/dev/null; then
        postprocess_sbom "/workspace/output/sboms/${sbom_name}.spdx.json" "$display_name"
        if upload_sbom_to_tpa "/workspace/output/sboms/${sbom_name}.spdx.json"; then
          uploaded_tpa=$((uploaded_tpa + 1))
        fi
      else
        echo "  Failed to scan $display_name"
      fi
    else
      echo "  $display_name tarball not found, skipping"
    fi
  }

  scan_cli_tool "/workspace/output/cli-tools/openshift-client-linux.tar.gz" \
    "cli-openshift-client-linux" \
    "openshift-client-linux $(params.oc-version)"

  scan_cli_tool "/workspace/output/cli-tools/openshift-install-linux.tar.gz" \
    "cli-openshift-install-linux" \
    "openshift-install-linux $(params.oc-version)"

  scan_cli_tool "/workspace/output/cli-tools/oc-mirror.tar.gz" \
    "cli-oc-mirror" \
    "oc-mirror $(params.oc-version)"

  scan_cli_tool "/workspace/output/cli-tools/mirror-registry.tar.gz" \
    "cli-mirror-registry" \
    "mirror-registry $(params.mirror-registry-version)"
else
  echo "--- CLI tools scanning skipped (disabled or not present) ---"
fi

echo "Uploaded $uploaded_tpa additional SBOMs to TPA"

# === Build Bundle SBOM ===
echo "--- Building Bundle SBOM ---"

BUNDLE_FILE=$(find /workspace/output -maxdepth 1 \( -name "*-complete.tar" -o -name "*-update.tar" \) -type f | head -1)
if [ -z "$BUNDLE_FILE" ]; then
  echo "No bundle file found, skipping bundle SBOM creation"
  exit 0
fi

BUNDLE_FILENAME=$(basename "$BUNDLE_FILE")
BUNDLE_SHA256=$(sha256sum "$BUNDLE_FILE" | awk '{print $1}')
BUNDLE_PACKAGE_ID="SPDXRef-Package-Bundle-${COLLECTION_NAME}"
BUNDLE_SBOM="/workspace/output/sboms/bundle-${COLLECTION_NAME}.spdx.json"

echo "Bundle: $BUNDLE_FILENAME (SHA256: $BUNDLE_SHA256)"

# Collect child packages, external refs, and relationships into temp files to avoid ARG_MAX
TMPDIR_SBOM=$(mktemp -d)
echo '[]' > "$TMPDIR_SBOM/child_packages.json"
echo '[]' > "$TMPDIR_SBOM/ext_refs.json"
echo '[]' > "$TMPDIR_SBOM/contains_rels.json"

for sbom_file in $(find /workspace/output/sboms -name "*.spdx.json" ! -name "bundle-*.spdx.json" -type f | sort); do
  sbom_name=$(basename "$sbom_file" .spdx.json)

  pkg=$(jq -c '.packages[0] // empty' "$sbom_file" 2>/dev/null)
  if [ -n "$pkg" ] && [ "$pkg" != "null" ]; then
    jq --argjson p "$pkg" '. + [$p]' "$TMPDIR_SBOM/child_packages.json" > "$TMPDIR_SBOM/tmp.json" && mv "$TMPDIR_SBOM/tmp.json" "$TMPDIR_SBOM/child_packages.json"
  fi

  sbom_checksum=$(sha256sum "$sbom_file" | awk '{print $1}')
  jq \
    --arg id "DocumentRef-${sbom_name}" \
    --arg uri "https://mirror-operator/sboms/${sbom_name}" \
    --arg sum "$sbom_checksum" \
    '. + [{"externalDocumentId": $id, "spdxDocument": $uri, "checksum": {"algorithm": "SHA256", "checksumValue": $sum}}]' \
    "$TMPDIR_SBOM/ext_refs.json" > "$TMPDIR_SBOM/tmp.json" && mv "$TMPDIR_SBOM/tmp.json" "$TMPDIR_SBOM/ext_refs.json"

  main_pkg_id=$(jq -r '.packages[0].SPDXID // "SPDXRef-Package"' "$sbom_file" 2>/dev/null || echo "SPDXRef-Package")
  jq \
    --arg bundle "$BUNDLE_PACKAGE_ID" \
    --arg child "$main_pkg_id" \
    '. + [{"spdxElementId": $bundle, "relationshipType": "CONTAINS", "relatedSpdxElement": $child}]' \
    "$TMPDIR_SBOM/contains_rels.json" > "$TMPDIR_SBOM/tmp.json" && mv "$TMPDIR_SBOM/tmp.json" "$TMPDIR_SBOM/contains_rels.json"
done

CHILD_COUNT=$(jq 'length' "$TMPDIR_SBOM/child_packages.json")

# Build the complete bundle SBOM using --slurpfile to avoid ARG_MAX
jq -n \
  --arg ns "https://mirror-operator/bundles/${COLLECTION_NAME}/$(date -u +%Y%m%d%H%M%S)" \
  --arg created "$(date -u +%Y-%m-%dT%H:%M:%SZ)" \
  --arg bundleId "$BUNDLE_PACKAGE_ID" \
  --arg bundleName "$BUNDLE_FILENAME" \
  --arg collName "$COLLECTION_NAME" \
  --arg s3Bucket "$(params.s3-bucket)" \
  --arg bundleSha "$BUNDLE_SHA256" \
  --arg childCount "$CHILD_COUNT" \
  --slurpfile childPkgs "$TMPDIR_SBOM/child_packages.json" \
  --slurpfile extRefs "$TMPDIR_SBOM/ext_refs.json" \
  --slurpfile containsRels "$TMPDIR_SBOM/contains_rels.json" \
  '{
    spdxVersion: "SPDX-2.3",
    dataLicense: "CC0-1.0",
    SPDXID: "SPDXRef-DOCUMENT",
    name: "OCI Mirror Bundle",
    documentNamespace: $ns,
    creationInfo: {
      created: $created,
      creators: ["Tool: mirror-operator-collection-pipeline"],
      licenseListVersion: "3.21"
    },
    packages: ([{
      SPDXID: $bundleId,
      name: $bundleName,
      versionInfo: $collName,
      downloadLocation: ("s3://" + $s3Bucket + "/" + $collName + "/" + $bundleName),
      filesAnalyzed: false,
      checksums: [{algorithm: "SHA256", checksumValue: $bundleSha}],
      externalRefs: [{
        referenceCategory: "PACKAGE-MANAGER",
        referenceType: "purl",
        referenceLocator: ("pkg:oci/mirror-bundle@" + $collName + "?checksum=sha256:" + $bundleSha)
      }],
      primaryPackagePurpose: "CONTAINER",
      description: ("OCI mirror bundle containing " + $childCount + " child components (OCI images, CLI tools, architect images)")
    }] + $childPkgs[0]),
    externalDocumentRefs: $extRefs[0],
    relationships: ([{
      spdxElementId: "SPDXRef-DOCUMENT",
      relationshipType: "DESCRIBES",
      relatedSpdxElement: $bundleId
    }] + $containsRels[0])
  }' > "$BUNDLE_SBOM"

rm -rf "$TMPDIR_SBOM"

echo "=== Bundle SBOM Created ==="
echo "File: bundle-${COLLECTION_NAME}.spdx.json"
jq -r '.packages | length | "Total packages: \(.)"' "$BUNDLE_SBOM"
jq -r '.externalDocumentRefs | length | "External document refs: \(.)"' "$BUNDLE_SBOM"
jq -r '.relationships | map(select(.relationshipType == "CONTAINS")) | length | "Contains relationships: \(.)"' "$BUNDLE_SBOM"
`},
					},
				},
			},
			"workspaces": []map[string]interface{}{
				{"name": "output"},
				{"name": "tpa-oidc-secret"},
			},
		},

		// Task 9: upload-sbom (upload SBOMs to TPA)
		{
			"name":     "upload-sbom",
			"retries":  2,
			"runAfter": []string{"create-bundle-sbom"},
			"when": []map[string]interface{}{
				{"input": "$(params.has-tpa)", "operator": "in", "values": []string{"true"}},
			},
			"taskSpec": map[string]interface{}{
				"results": []map[string]interface{}{
					{
						"name":        "sbom-url",
						"description": "URL to view uploaded SBOMs in TPA",
					},
				},
				"steps": []map[string]interface{}{
					{
						"name":    "upload-sbom",
						"image":   "$(params.mirror-image)",
						"command": []string{"/bin/sh", "-c"},
						"args": []string{`
set -e
echo "=== Uploading SBOMs to TPA ==="

CLIENT_SECRET=$(cat /workspace/tpa-oidc-secret/clientSecret)

refresh_token() {
  TPA_TOKEN=$(curl -s -X POST "$(params.tpa-oidc-issuer)/protocol/openid-connect/token" \
    -d "client_id=$(params.tpa-oidc-client-id)" \
    -d "client_secret=$CLIENT_SECRET" \
    -d "grant_type=client_credentials" | jq -r '.access_token')
  TOKEN_TIME=$(date +%s)
}

refresh_token

# Get collection name from working PVC
COLLECTION_NAME="$(params.collection-name)"

upload_sbom() {
  local sbom_file="$1"
  # Refresh token if older than 4 minutes (tokens expire at 5 min)
  local now=$(date +%s)
  if [ $((now - TOKEN_TIME)) -ge 240 ]; then
    echo "Refreshing OIDC token..."
    refresh_token
  fi
  curl -s -w "\nHTTP_CODE:%{http_code}" -X POST \
    -H "Authorization: Bearer $TPA_TOKEN" \
    -H "Content-Type: application/json" \
    -d @"$sbom_file" \
    "https://$(params.tpa-host)/api/v2/sbom"
}

# Image SBOMs were already uploaded to TPA during the syft-sbom task
echo "Skipping image SBOM upload (already uploaded during syft-sbom task)"
UPLOAD_COUNT=0

# Upload bundle SBOM last and capture its ID for the result URL
BUNDLE_SBOM_ID=""
for bundle_sbom in /workspace/output/sboms/bundle-*.spdx.json; do
  if [ -f "$bundle_sbom" ]; then
    echo "Uploading bundle SBOM: $(basename $bundle_sbom)"
    RESPONSE=$(upload_sbom "$bundle_sbom")

    HTTP_CODE=$(echo "$RESPONSE" | grep "HTTP_CODE:" | cut -d: -f2)
    RESPONSE_BODY=$(echo "$RESPONSE" | grep -v "HTTP_CODE:")

    if [ "$HTTP_CODE" = "200" ] || [ "$HTTP_CODE" = "201" ]; then
      UPLOAD_COUNT=$((UPLOAD_COUNT + 1))
      # Extract bundle SBOM ID from response
      BUNDLE_SBOM_ID=$(echo "$RESPONSE_BODY" | jq -r '.id // empty')
      echo "✓ Successfully uploaded bundle SBOM"
      echo "Bundle SBOM ID: $BUNDLE_SBOM_ID"
    else
      echo "✗ Failed to upload bundle SBOM - HTTP $HTTP_CODE"
      echo "Response: $RESPONSE_BODY"
    fi
  fi
done

echo "=== SBOM upload complete ==="
echo "Uploaded $UPLOAD_COUNT SBOMs to TPA"

# Write SBOM URL result - use bundle SBOM ID if available
if [ -n "$BUNDLE_SBOM_ID" ]; then
  SBOM_URL="https://$(params.tpa-host)/sboms/${BUNDLE_SBOM_ID}"
  echo -n "$SBOM_URL" > $(results.sbom-url.path)
  echo "Bundle SBOM URL: $SBOM_URL"
else
  # Fallback to search if no bundle ID
  SBOM_URL="https://$(params.tpa-host)/sboms?q=${COLLECTION_NAME}"
  echo -n "$SBOM_URL" > $(results.sbom-url.path)
  echo "Search URL: $SBOM_URL"
fi
`},
					},
				},
			},
			"workspaces": []map[string]interface{}{
				{"name": "output"},
				{"name": "tpa-oidc-secret"},
			},
		},

		// Task 10: export-architect-images (save frontend/backend/plugin images as tarballs)
		{
			"name":     "export-architect-images",
			"retries":  2,
			"runAfter": []string{"sign-images"},
			"when": []map[string]interface{}{
				{"input": "$(params.architect-export-enabled)", "operator": "in", "values": []string{"true"}},
			},
			"taskSpec": map[string]interface{}{
				"steps": []map[string]interface{}{
					{
						"name":    "save-images",
						"image":   r.SkopeoImage,
						"command": []string{"/bin/sh", "-c"},
						"args": []string{`
set -e
echo "=== Exporting Airgap Architect images from intermediate registry ==="

rm -f /workspace/output/airgap-architect-frontend.tar.gz
rm -f /workspace/output/airgap-architect-backend.tar.gz

INTERMEDIATE_REGISTRY="$(params.intermediate-registry)"
AUTHFILE="/workspace/pull-secret/.dockerconfigjson"

# relatedImages are mirrored by digest under the full namespace path.
# OLM injects digest refs via RELATED_IMAGE_* env vars, but if the operator
# runs outside OLM the defaults use :latest tags which don't exist in
# intermediate. In that case, discover the sha256-* tag from the registry.
strip_ref() {
  local ref="$1"
  ref="${ref%%@*}"
  local base="${ref%/*}"
  local name="${ref##*/}"
  name="${name%%:*}"
  echo "${base}/${name}"
}

resolve_intermediate_path() {
  local param="$1"
  local path=$(echo "$param" | sed 's|^[^/]*/||')
  case "$path" in
    *@sha256:*) echo "$path"; return ;;
  esac
  # Tag ref — check if the tag exists, otherwise find a sha256-* tag
  local repo_path=$(echo "$path" | sed 's|:.*||')
  if ! skopeo inspect --authfile="$AUTHFILE" "docker://${INTERMEDIATE_REGISTRY}/${path}" >/dev/null 2>&1; then
    local digest_tag=$(skopeo list-tags --authfile="$AUTHFILE" \
      "docker://${INTERMEDIATE_REGISTRY}/${repo_path}" 2>/dev/null \
      | grep -o '"sha256-[^"]*"' | head -1 | tr -d '"')
    if [ -n "$digest_tag" ]; then
      echo "  Tag not found, using discovered tag: ${digest_tag}" >&2
      echo "${repo_path}:${digest_tag}"
      return
    fi
  fi
  echo "$path"
}

echo "Copying frontend image..."
FRONTEND_PATH=$(resolve_intermediate_path "$(params.architect-frontend-image)")
FRONTEND_NAME=$(strip_ref "$(params.architect-frontend-image)")
skopeo copy --authfile="$AUTHFILE" \
  "docker://${INTERMEDIATE_REGISTRY}/${FRONTEND_PATH}" \
  "docker-archive:/workspace/output/airgap-architect-frontend.tar.gz:${FRONTEND_NAME}:latest"
echo "  ✓ Frontend exported"

echo "Copying backend image..."
BACKEND_PATH=$(resolve_intermediate_path "$(params.architect-backend-image)")
BACKEND_NAME=$(strip_ref "$(params.architect-backend-image)")
skopeo copy --authfile="$AUTHFILE" \
  "docker://${INTERMEDIATE_REGISTRY}/${BACKEND_PATH}" \
  "docker-archive:/workspace/output/airgap-architect-backend.tar.gz:${BACKEND_NAME}:latest"
echo "  ✓ Backend exported"

echo "Images exported successfully:"
ls -lh /workspace/output/airgap-architect-*.tar.gz
`},
					},
				},
			},
			"workspaces": []map[string]interface{}{
				{"name": "output"},
				{"name": "pull-secret"},
			},
		},

		// Task 10.5: download-cli-tools (download OpenShift CLI binaries for airgapped use)
		{
			"name":     "download-cli-tools",
			"retries":  2,
			"runAfter": []string{"export-architect-images"},
			"when": []map[string]interface{}{
				{"input": "$(params.cli-tools-enabled)", "operator": "in", "values": []string{"true"}},
			},
			"taskSpec": map[string]interface{}{
				"steps": []map[string]interface{}{
					{
						"name":    "download-tools",
						"image":   r.UBI9Image,
						"command": []string{"/bin/bash", "-c"},
						"args": []string{`
set -ex
echo "=== Downloading OpenShift CLI tools for airgapped bundle ==="

# Create CLI tools directory
CLI_DIR="/workspace/output/cli-tools"
mkdir -p "$CLI_DIR"

# Determine versions (default to latest stable if not specified)
OC_VERSION="$(params.oc-version)"
MIRROR_REGISTRY_VERSION="$(params.mirror-registry-version)"

# Base URL for OpenShift clients
MIRROR_BASE="https://mirror.openshift.com/pub/openshift-v4/clients"

echo "Downloading oc CLI (version: $OC_VERSION)..."
curl -L "${MIRROR_BASE}/ocp/${OC_VERSION}/openshift-client-linux.tar.gz" \
  -o "$CLI_DIR/openshift-client-linux.tar.gz"

echo "Downloading openshift-install (version: $OC_VERSION, RHEL9/FIPS)..."
if ! curl -f -L "${MIRROR_BASE}/ocp/${OC_VERSION}/openshift-install-rhel9-amd64.tar.gz" \
  -o "$CLI_DIR/openshift-install-linux.tar.gz" 2>/dev/null; then
  echo "RHEL9 installer archive unavailable; trying legacy filename..."
  curl -f -L "${MIRROR_BASE}/ocp/${OC_VERSION}/openshift-install-linux.tar.gz" \
    -o "$CLI_DIR/openshift-install-linux.tar.gz"
fi

echo "Downloading oc-mirror standalone binary (RHEL9/FIPS)..."
OC_MIRROR_URL="${MIRROR_BASE}/ocp/${OC_VERSION}/oc-mirror.rhel9.tar.gz"
if ! curl -f -L "$OC_MIRROR_URL" -o "$CLI_DIR/oc-mirror.tar.gz" 2>/dev/null; then
  echo "Version-specific oc-mirror archive unavailable; using current stable RHEL9 build..."
  curl -f -L "${MIRROR_BASE}/ocp/stable/oc-mirror.rhel9.tar.gz" \
    -o "$CLI_DIR/oc-mirror.tar.gz"
fi

echo "Downloading mirror-registry installer..."
# mirror-registry is in the cgw path with architecture-specific naming
if [ "$MIRROR_REGISTRY_VERSION" = "latest" ]; then
  REGISTRY_URL="https://mirror.openshift.com/pub/cgw/mirror-registry/latest/mirror-registry-amd64.tar.gz"
else
  REGISTRY_URL="https://mirror.openshift.com/pub/cgw/mirror-registry/${MIRROR_REGISTRY_VERSION}/mirror-registry-amd64.tar.gz"
fi

curl -f -L "$REGISTRY_URL" -o "$CLI_DIR/mirror-registry.tar.gz"

echo "Verifying downloads..."
ls -lh "$CLI_DIR"
du -sh "$CLI_DIR"

# Validate downloaded files are not error pages (check file size)
for file in "$CLI_DIR"/*.tar.gz; do
  if [ -f "$file" ]; then
    size=$(stat -f%z "$file" 2>/dev/null || stat -c%s "$file" 2>/dev/null)
    if [ "$size" -lt 1000 ]; then
      echo "WARNING: $(basename $file) is suspiciously small ($size bytes) - likely a download error"
      echo "Contents:"
      head -5 "$file"
      rm -f "$file"
    fi
  fi
done

echo "Valid downloads:"
ls -lh "$CLI_DIR"

# Fail the task if critical tools are missing
MISSING_TOOLS=""
for tool in openshift-client-linux.tar.gz openshift-install-linux.tar.gz oc-mirror.tar.gz mirror-registry.tar.gz; do
  if [ ! -f "$CLI_DIR/$tool" ]; then
    MISSING_TOOLS="$MISSING_TOOLS $tool"
  fi
done

if [ -n "$MISSING_TOOLS" ]; then
  echo ""
  echo "ERROR: Critical CLI tools failed to download:$MISSING_TOOLS"
  echo "Please check the download URLs or network connectivity"
  exit 1
fi

echo ""
echo "✓ All CLI tools downloaded successfully"

# Create versions manifest for documentation
cat > "$CLI_DIR/VERSIONS.txt" <<EOF
OpenShift CLI Tools Bundle
Generated: $(date -u +"%Y-%m-%d %H:%M:%S UTC")

Included Tools:
- oc: $OC_VERSION
- openshift-install: $OC_VERSION
- oc-mirror: dev-preview
- mirror-registry: $MIRROR_REGISTRY_VERSION

Usage:
  Extract all tarballs to get the binaries:
  tar -xzf openshift-client-linux.tar.gz
  tar -xzf openshift-install-linux.tar.gz
  tar -xzf oc-mirror.tar.gz
  tar -xzf mirror-registry.tar.gz

Mirror Registry Installation:
  ./mirror-registry install --quayHostname <hostname>
EOF

echo "=== CLI tools download complete ==="
cat "$CLI_DIR/VERSIONS.txt"
`},
					},
				},
			},
			"workspaces": []map[string]interface{}{
				{"name": "output"},
			},
		},

		// Task 10.6: download-rhcos-images (download RHCOS ISO and rootFS for ACM host inventory)
		// Runs early with no dependencies so the RHCOS server image is ready before oc-mirror
		pipelines.DownloadRHCOSTask(r.UBI9Image),

		// Task 10.7: build-rhcos-server (build OCI image with nginx + RHCOS boot files, push to intermediate registry)
		pipelines.BuildRHCOSServerTask(),

		// Task 11: copy-import-script (copy script from ConfigMap to output)
		{
			"name":     "copy-import-script",
			"runAfter": []string{"download-cli-tools"},
			"taskSpec": map[string]interface{}{
				"steps": []map[string]interface{}{
					{
						"name":    "copy-script",
						"image":   r.UBI9MinimalImage,
						"command": []string{"/bin/sh", "-c"},
						"args": []string{`
set -e
echo "=== Copying Airgap Architect import script and CRDs to bundle ==="
cp /workspace/architect-script/import-airgap-architect.sh /workspace/output/import-airgap-architect.sh
chmod +x /workspace/output/import-airgap-architect.sh

mkdir -p /workspace/output/bundledCrds
for f in /workspace/architect-script/00-crd-*.yaml; do
  [ -f "$f" ] && cp "$f" /workspace/output/bundledCrds/
done
echo "Bundled CRDs:"
ls -lh /workspace/output/bundledCrds/ 2>/dev/null || echo "(none found)"
`},
					},
				},
			},
			"workspaces": []map[string]interface{}{
				{"name": "output"},
				{"name": "architect-script"},
			},
		},

		// Task 12: repackage-bundle (combine oc-mirror output with architect artifacts)
		{
			"name":     "repackage-bundle",
			"runAfter": []string{"copy-import-script", "mirror-from-intermediate", "oc-mirror", "download-cli-tools"},
			"taskSpec": map[string]interface{}{
				"steps": []map[string]interface{}{
					{
						"name":    "repackage",
						"image":   r.UBI9Image,
						"command": []string{"/bin/sh", "-c"},
						"args": []string{`
set -ex
echo "=== Creating bundle with Airgap Architect artifacts ==="

cd /workspace/output

# Copy ImageSetConfiguration from config workspace to output
if [ -f "/workspace/config/imageset-config.yaml" ]; then
  echo "Copying ImageSetConfiguration to bundle..."
  cp /workspace/config/imageset-config.yaml .
fi

COLLECTION_NAME="$(params.collection-name)"
PARENT_PIPELINE="$(params.parent-pipeline)"

# Collect mirror tar files — parent tars were moved to parent-archives/ before oc-mirror,
# so only new delta tars remain in the output root for update collections
MIRROR_TARS=$(ls -1 mirror_*.tar 2>/dev/null || echo "")

if [ -z "$MIRROR_TARS" ]; then
  echo "WARNING: No oc-mirror .tar bundle found"
fi

if [ -n "$PARENT_PIPELINE" ]; then
  # Update/child collection: lightweight bundle with only delta content
  FINAL_BUNDLE_NAME="${COLLECTION_NAME}-update.tar"
  echo "=== Creating lightweight update bundle ==="

  SMALL_CONTENTS=""
  if [ -f "imageset-config.yaml" ]; then
    SMALL_CONTENTS="$SMALL_CONTENTS imageset-config.yaml"
  fi
  if [ -f "idms-oc-mirror.yaml" ]; then
    SMALL_CONTENTS="$SMALL_CONTENTS idms-oc-mirror.yaml"
  fi
  if [ -f "itms-oc-mirror.yaml" ]; then
    SMALL_CONTENTS="$SMALL_CONTENTS itms-oc-mirror.yaml"
  fi

  if [ -n "$SMALL_CONTENTS" ]; then
    tar -b 2048 -cf "$FINAL_BUNDLE_NAME" $SMALL_CONTENTS
  fi

  if [ -n "$MIRROR_TARS" ]; then
    echo "=== Appending mirror archives ($(du -sh $MIRROR_TARS | cut -f1)) ==="
    if [ -f "$FINAL_BUNDLE_NAME" ]; then
      tar -b 2048 -rf "$FINAL_BUNDLE_NAME" --transform='s,^,archives/,' $MIRROR_TARS
    else
      tar -b 2048 -cf "$FINAL_BUNDLE_NAME" --transform='s,^,archives/,' $MIRROR_TARS
    fi
  fi
else
  # Root collection: full standalone bundle
  FINAL_BUNDLE_NAME="${COLLECTION_NAME}-complete.tar"
  echo "=== Creating full bundle ==="

  SMALL_CONTENTS=""

  for artifact in airgap-architect-frontend.tar.gz airgap-architect-backend.tar.gz import-airgap-architect.sh; do
    if [ -f "$artifact" ]; then
      SMALL_CONTENTS="$SMALL_CONTENTS $artifact"
    fi
  done

  if [ -d "bundledCrds" ] && [ -n "$(ls -A bundledCrds/ 2>/dev/null)" ]; then
    echo "Including bundledCrds/ in bundle"
    SMALL_CONTENTS="$SMALL_CONTENTS bundledCrds"
  fi

  if [ -f "imageset-config.yaml" ]; then
    echo "Including ImageSetConfiguration in bundle"
    SMALL_CONTENTS="$SMALL_CONTENTS imageset-config.yaml"
  fi

  if [ -f "idms-oc-mirror.yaml" ]; then
    SMALL_CONTENTS="$SMALL_CONTENTS idms-oc-mirror.yaml"
  fi
  if [ -f "itms-oc-mirror.yaml" ]; then
    SMALL_CONTENTS="$SMALL_CONTENTS itms-oc-mirror.yaml"
  fi

  if [ -d "cli-tools" ] && [ "$(params.cli-tools-enabled)" = "true" ]; then
    echo "Including CLI tools in bundle"
    SMALL_CONTENTS="$SMALL_CONTENTS cli-tools"
  fi

  # Include SBOM if available (generated by create-bundle-sbom task)
  BUNDLE_SBOM=$(ls -1 /workspace/output/sboms/bundle-*.spdx.json 2>/dev/null | head -1)
  if [ -n "$BUNDLE_SBOM" ]; then
    echo "Including SBOM in bundle"
    cp "$BUNDLE_SBOM" sbom.spdx.json
    SMALL_CONTENTS="$SMALL_CONTENTS sbom.spdx.json"
  fi

  # Generate README with usage instructions
  cat > README.md <<'READMEEOF'
# Airgap Complete Bundle

## Contents

- archives/         Mirrored OpenShift container images (oc-mirror output)
- airgap-architect-*.tar.gz          Standalone Architect UI images
- import-airgap-architect.sh         Bootstrap script for the Architect UI
- imageset-config.yaml               ImageSetConfiguration used for this collection
- sbom.spdx.json                     SPDX SBOM covering all bundled content (if available)
- idms-oc-mirror.yaml / itms-oc-mirror.yaml   ImageDigestMirrorSet / ImageTagMirrorSet
- cli-tools/                         OpenShift CLI tools (if included)

## IMPORTANT: Extraction Location

**You must extract this bundle to the correct directory before use.**

On systems with SELinux or fapolicyd enabled (RHEL, STIG-hardened systems),
binaries and scripts must reside in a trusted path to be executable.
Extract to /opt/bundle (or the path configured in your DisconnectedPlatform
importPath field) rather than your home directory or a temporary location:

     sudo mkdir -p /opt/bundle
     sudo tar -xf <bundle>.tar -C /opt/bundle
     cd /opt/bundle

If you extract to a different directory, fapolicyd may block execution of
the bundled scripts and CLI tools, and oc-mirror may fail due to SELinux
context denials.

## Quick Start

1. Verify the bundle (if cosign is available):

     cosign verify-blob --bundle <bundle>.tar.bundle <bundle>.tar

2. Extract the bundle to /opt/bundle (see IMPORTANT section above):

     sudo mkdir -p /opt/bundle
     sudo tar -xf <bundle>.tar -C /opt/bundle
     cd /opt/bundle

3. Run the import script with no arguments to be guided through the available
   options:

     ./import-airgap-architect.sh

4. Open a browser to http://localhost:5173 to access the Architect UI.

5. Use the UI to configure and bootstrap your disconnected OpenShift cluster
   using the mirrored content in the archives/ directory.

## Stopping the UI

     ./import-airgap-architect.sh stop

## Additional Commands

Run "./import-airgap-architect.sh --help" for all available commands including
mirror-registry installation and oc-mirror operations.
READMEEOF
  SMALL_CONTENTS="$SMALL_CONTENTS README.md"

  tar -b 2048 -cf "$FINAL_BUNDLE_NAME" $SMALL_CONTENTS

  if [ -n "$MIRROR_TARS" ]; then
    echo "=== Appending mirror archives ($(du -sh $MIRROR_TARS | cut -f1)) ==="
    tar -b 2048 -rf "$FINAL_BUNDLE_NAME" --transform='s,^,archives/,' $MIRROR_TARS
  fi
fi

echo "Bundle contents:"
tar tf "$FINAL_BUNDLE_NAME" | head -20
echo "..."

echo "Final bundle created: $FINAL_BUNDLE_NAME"
ls -lh "$FINAL_BUNDLE_NAME"

# Clean up parent archives after repackaging
rm -rf /workspace/output/parent-archives

echo "=== Bundle creation complete ==="
`},
					},
				},
			},
			"workspaces": []map[string]interface{}{
				{"name": "output"},
				{"name": "config"},
			},
		},

		// Task 13: upload-to-s3 (upload artifacts to S3 bucket)
		{
			"name":     "upload-to-s3",
			"retries":  2,
			"runAfter": []string{"upload-sbom"},
			"taskSpec": map[string]interface{}{
				"results": []map[string]interface{}{
					{
						"name":        "bundle-url",
						"description": "S3 URL to the uploaded bundle",
					},
					{
						"name":        "signature-url",
						"description": "S3 URL to the bundle signature",
					},
				},
				"steps": []map[string]interface{}{
					{
						"name":    "upload-artifacts",
						"image":   "docker.io/amazon/aws-cli:latest",
						"command": []string{"/bin/sh", "-c"},
						"args": []string{`
set -e
echo "Uploading artifacts to S3..."

# Disable the AWS CRT (Common Runtime) backend so --cli-read-timeout is
# honoured for the first-byte wait. Without this, AWS CLI v2 uses the CRT
# library which has its own ~60s first-byte timeout that ignores the CLI flag,
# causing AWS_ERROR_HTTP_RESPONSE_FIRST_BYTE_TIMEOUT on slow NooBaa responses.
export AWS_CRT_DISABLE=1

# Tune S3 multipart upload — use smaller chunks and fewer concurrent
# requests to avoid overwhelming the NooBaa endpoint on large bundles
aws configure set default.s3.multipart_chunksize 128MB
aws configure set default.s3.multipart_threshold 128MB
aws configure set default.s3.max_concurrent_requests 5
aws configure set default.s3.payload_signing_enabled false

S3_TIMEOUT_ARGS="--cli-read-timeout 600 --cli-connect-timeout 30"

upload_with_retry() {
  local src="$1"
  shift
  local max_attempts=3
  local attempt=1
  while [ $attempt -le $max_attempts ]; do
    echo "Upload attempt $attempt/$max_attempts: $(basename "$src")"
    if aws s3 cp "$src" "$@" $S3_TIMEOUT_ARGS; then
      return 0
    fi
    echo "Attempt $attempt failed, retrying in 10s..."
    sleep 10
    attempt=$((attempt + 1))
  done
  echo "ERROR: Upload failed after $max_attempts attempts: $(basename "$src")"
  return 1
}

# Collection name from working-pvc-name (format: collection-storage-<name>)
COLLECTION_NAME="$(params.collection-name)"

# Upload only the final bundle and its signature/attestation
BUNDLE_FILE=""
SIG_FILE=""

# Determine bundle filename based on whether this is an update or root collection
if [ -n "$(params.parent-pipeline)" ]; then
  BUNDLE_FILENAME="${COLLECTION_NAME}-update.tar"
else
  BUNDLE_FILENAME="${COLLECTION_NAME}-complete.tar"
fi
FINAL_BUNDLE="/workspace/output/${BUNDLE_FILENAME}"

if [ -f "$FINAL_BUNDLE" ]; then
  echo "Uploading final bundle: $BUNDLE_FILENAME to s3://$(params.s3-bucket)/$COLLECTION_NAME/"
  upload_with_retry "$FINAL_BUNDLE" "s3://$(params.s3-bucket)/$COLLECTION_NAME/$BUNDLE_FILENAME" \
    --endpoint-url="$(params.s3-endpoint)" \
    --region="$(params.s3-region)" \
    --content-type="application/x-tar"
  BUNDLE_FILE="$BUNDLE_FILENAME"

  # Upload signature and attestation bundle — validate first (SIGN-005)
  if [ -f "${FINAL_BUNDLE}.sig" ]; then
    if ! base64 -d "${FINAL_BUNDLE}.sig" >/dev/null 2>&1; then
      echo "ERROR: ${BUNDLE_FILENAME}.sig is not valid base64 — keyless signing failed. Aborting upload."
      exit 1
    fi
    if [ ! -f "${FINAL_BUNDLE}.bundle" ]; then
      echo "ERROR: ${BUNDLE_FILENAME}.bundle is missing — keyless signing did not complete. Aborting upload."
      exit 1
    fi
    echo "Uploading bundle signature..."
    upload_with_retry "${FINAL_BUNDLE}.sig" "s3://$(params.s3-bucket)/$COLLECTION_NAME/${BUNDLE_FILENAME}.sig" \
      --endpoint-url="$(params.s3-endpoint)" \
      --region="$(params.s3-region)"
    SIG_FILE="${BUNDLE_FILENAME}.sig"
    echo "Uploading bundle attestation..."
    upload_with_retry "${FINAL_BUNDLE}.bundle" "s3://$(params.s3-bucket)/$COLLECTION_NAME/${BUNDLE_FILENAME}.bundle" \
      --endpoint-url="$(params.s3-endpoint)" \
      --region="$(params.s3-region)"
  fi
else
  echo "ERROR: Final bundle not found at $FINAL_BUNDLE"
  ls -lh /workspace/output/
  exit 1
fi

# Upload bundle SBOM and its signature if they exist
if [ -f /workspace/output/sboms/bundle-*.spdx.json ]; then
  for sbomfile in /workspace/output/sboms/bundle-*.spdx.json; do
    FILENAME=$(basename "$sbomfile")
    echo "Uploading bundle SBOM: $FILENAME to s3://$(params.s3-bucket)/$COLLECTION_NAME/"
    upload_with_retry "$sbomfile" "s3://$(params.s3-bucket)/$COLLECTION_NAME/$FILENAME" \
      --endpoint-url="$(params.s3-endpoint)" \
      --region="$(params.s3-region)"

    # Upload signature if it exists
    if [ -f "${sbomfile}.sig" ]; then
      upload_with_retry "${sbomfile}.sig" "s3://$(params.s3-bucket)/$COLLECTION_NAME/${FILENAME}.sig" \
        --endpoint-url="$(params.s3-endpoint)" \
        --region="$(params.s3-region)"
    fi

    # Upload bundle if it exists
    if [ -f "${sbomfile}.bundle" ]; then
      upload_with_retry "${sbomfile}.bundle" "s3://$(params.s3-bucket)/$COLLECTION_NAME/${FILENAME}.bundle" \
        --endpoint-url="$(params.s3-endpoint)" \
        --region="$(params.s3-region)"
    fi
  done
fi

echo "=== Upload complete ==="
aws s3 ls "s3://$(params.s3-bucket)/$COLLECTION_NAME/" --endpoint-url="$(params.s3-endpoint)" --region="$(params.s3-region)"

# Write result URLs
# Construct S3 URL based on endpoint
S3_BASE_URL="$(params.s3-endpoint)"
if [ -n "$BUNDLE_FILE" ]; then
  BUNDLE_URL="${S3_BASE_URL}/$(params.s3-bucket)/${COLLECTION_NAME}/${BUNDLE_FILE}"
  echo -n "$BUNDLE_URL" > $(results.bundle-url.path)
  echo "Bundle URL: $BUNDLE_URL"
fi

if [ -n "$SIG_FILE" ]; then
  SIG_URL="${S3_BASE_URL}/$(params.s3-bucket)/${COLLECTION_NAME}/${SIG_FILE}"
  echo -n "$SIG_URL" > $(results.signature-url.path)
  echo "Signature URL: $SIG_URL"
fi
`},
						"env": []map[string]interface{}{
							{
								"name": "AWS_ACCESS_KEY_ID",
								"valueFrom": map[string]interface{}{
									"secretKeyRef": map[string]interface{}{
										"name": "$(params.s3-secret-name)",
										"key":  "AWS_ACCESS_KEY_ID",
									},
								},
							},
							{
								"name": "AWS_SECRET_ACCESS_KEY",
								"valueFrom": map[string]interface{}{
									"secretKeyRef": map[string]interface{}{
										"name": "$(params.s3-secret-name)",
										"key":  "AWS_SECRET_ACCESS_KEY",
									},
								},
							},
						},
					},
				},
			},
			"workspaces": []map[string]interface{}{
				{"name": "output"},
			},
		},
	}

	proxyTasks := map[string]bool{
		"dry-run": true, "mirror-to-intermediate": true, "syft-sbom": true,
		"sign-images": true, "oc-mirror": true, "mirror-from-intermediate": true,
		"download-cli-tools": true, "upload-to-s3": true, "upload-sbom": true,
		"download-rhcos-images": true, "export-architect-images": true,
	}
	caTasks := map[string]bool{
		"dry-run": true, "mirror-to-intermediate": true, "syft-sbom": true,
		"sign-images": true, "oc-mirror": true, "mirror-from-intermediate": true,
		"build-rhcos-server": true, "export-architect-images": true,
	}

	for i, task := range tasks {
		name, _ := task["name"].(string)
		tasks[i] = injectProxyAndCAIntoTask(task, proxyTasks[name], caTasks[name])
	}

	return tasks
}

func (r *DisconnectedPlatformReconciler) buildPipelineFinallyTasks() []map[string]interface{} {
	return []map[string]interface{}{
		{
			"name": "cleanup-workspace",
			"taskSpec": map[string]interface{}{
				"steps": []map[string]interface{}{
					{
						"name":    "cleanup",
						"image":   r.UBI9MinimalImage,
						"command": []string{"/bin/sh", "-c"},
						"args": []string{`
set -x
echo "=== Pipeline finally cleanup ==="
echo "Pipeline status: $(tasks.status)"
df -h /workspace/output

echo "=== Cleaning up old bundle tars ==="
rm -f /workspace/output/collection-*.tar
rm -f /workspace/output/collection-*.tar.sig
rm -f /workspace/output/collection-*.tar.bundle

echo "=== Removing intermediate working artifacts ==="
rm -rf /workspace/output/working-dir
rm -rf /workspace/output/tmp
rm -rf /workspace/output/containers
rm -rf /workspace/output/sboms
rm -rf /workspace/output/sbom-cache
rm -rf /workspace/output/syft-cache

if [ "$(tasks.status)" != "Succeeded" ]; then
  echo "=== Pipeline failed — restoring cache snapshot ==="
  if [ -d /workspace/output/.cache-snapshot ]; then
    rm -rf /workspace/output/.oc-mirror
    rm -rf /workspace/output/.cache
    mv /workspace/output/.cache-snapshot/.oc-mirror /workspace/output/.oc-mirror 2>/dev/null || true
    mv /workspace/output/.cache-snapshot/.cache /workspace/output/.cache 2>/dev/null || true
    rm -rf /workspace/output/.cache-snapshot
    echo "Cache restored from snapshot"
  fi
else
  echo "=== Pipeline succeeded — removing cache snapshot ==="
  rm -rf /workspace/output/.cache-snapshot
fi

echo "=== Cleanup complete ==="
df -h /workspace/output
`},
					},
				},
			},
			"workspaces": []map[string]interface{}{
				{"name": "output"},
			},
		},
	}
}

// reconcileArtifactFileServer creates a single file server that mounts artifacts PVCs from completed CollectionPipelines
func (r *DisconnectedPlatformReconciler) reconcileArtifactFileServer(ctx context.Context, platform *mirrorv1.DisconnectedPlatform) error {
	logger := log.FromContext(ctx)

	namespace := architectNamespace
	name := "artifact-fileserver"

	// Get all CollectionPipelines to find completed ones
	pipelines := &mirrorv1.CollectionPipelineList{}
	if err := r.List(ctx, pipelines, client.InNamespace(namespace)); err != nil {
		return fmt.Errorf("failed to list CollectionPipelines: %w", err)
	}

	// Build volume mounts only for completed pipelines with artifacts PVCs
	var volumes []corev1.Volume
	var volumeMounts []corev1.VolumeMount

	for _, pipeline := range pipelines.Items {
		// Only mount if pipeline is Complete or Succeeded
		if pipeline.Status.Phase != "Complete" && pipeline.Status.Phase != "Succeeded" {
			continue
		}

		// Determine artifacts PVC name
		var artifactsPVCName string
		if pipeline.Spec.Incremental && pipeline.Spec.BaseVersion != "" {
			artifactsPVCName = fmt.Sprintf("collection-artifacts-%s", pipeline.Spec.BaseVersion)
		} else {
			artifactsPVCName = fmt.Sprintf("collection-artifacts-%s", pipeline.Name)
		}

		// Check if PVC exists and is Bound
		pvc := &corev1.PersistentVolumeClaim{}
		if err := r.Get(ctx, types.NamespacedName{Name: artifactsPVCName, Namespace: namespace}, pvc); err != nil {
			logger.Info("Skipping PVC (not found)", "pvc", artifactsPVCName, "pipeline", pipeline.Name)
			continue
		}

		if pvc.Status.Phase != corev1.ClaimBound {
			logger.Info("Skipping PVC (not bound)", "pvc", artifactsPVCName, "phase", pvc.Status.Phase)
			continue
		}

		// Check if any pods are currently using this PVC (to avoid conflicts with running tasks)
		pods := &corev1.PodList{}
		if err := r.List(ctx, pods, client.InNamespace(namespace)); err == nil {
			pvcInUse := false
			for _, pod := range pods.Items {
				if pod.Status.Phase == corev1.PodRunning || pod.Status.Phase == corev1.PodPending {
					for _, vol := range pod.Spec.Volumes {
						if vol.PersistentVolumeClaim != nil && vol.PersistentVolumeClaim.ClaimName == artifactsPVCName {
							logger.Info("Skipping PVC (in use by pod)", "pvc", artifactsPVCName, "pod", pod.Name)
							pvcInUse = true
							break
						}
					}
					if pvcInUse {
						break
					}
				}
			}
			if pvcInUse {
				continue
			}
		}

		// Mount this PVC at /opt/app-root/src/<pipeline-name>
		volumeName := fmt.Sprintf("artifacts-%s", pipeline.Name)
		volumes = append(volumes, corev1.Volume{
			Name: volumeName,
			VolumeSource: corev1.VolumeSource{
				PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{
					ClaimName: artifactsPVCName,
					ReadOnly:  true,
				},
			},
		})
		volumeMounts = append(volumeMounts, corev1.VolumeMount{
			Name:      volumeName,
			MountPath: fmt.Sprintf("/opt/app-root/src/%s", pipeline.Name),
			ReadOnly:  true,
		})
	}

	if len(volumes) == 0 {
		logger.Info("No completed collections with bound artifacts PVCs, skipping file server")
		// TODO: Delete existing file server deployment if it exists
		return nil
	}

	// Create nginx deployment
	replicas := int32(1)
	deployment := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: namespace,
		},
		Spec: appsv1.DeploymentSpec{
			Replicas: &replicas,
			Selector: &metav1.LabelSelector{
				MatchLabels: map[string]string{"app": name},
			},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels: map[string]string{"app": name},
				},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{
						{
							Name:  "nginx",
							Image: "registry.access.redhat.com/ubi9/nginx-122:latest",
							Ports: []corev1.ContainerPort{
								{ContainerPort: 8080, Protocol: corev1.ProtocolTCP},
							},
							VolumeMounts: volumeMounts,
						},
					},
					Volumes: volumes,
				},
			},
		},
	}

	if err := ctrl.SetControllerReference(platform, deployment, r.Scheme); err != nil {
		return fmt.Errorf("failed to set owner reference on deployment: %w", err)
	}

	// Create or update deployment
	existing := &appsv1.Deployment{}
	if err := r.Get(ctx, client.ObjectKeyFromObject(deployment), existing); err == nil {
		deployment.SetResourceVersion(existing.GetResourceVersion())
		if err := r.Update(ctx, deployment); err != nil {
			return fmt.Errorf("failed to update artifact fileserver deployment: %w", err)
		}
		logger.Info("Updated artifact fileserver deployment", "volumes", len(volumes))
	} else if apierrors.IsNotFound(err) {
		if err := r.Create(ctx, deployment); err != nil {
			return fmt.Errorf("failed to create artifact fileserver deployment: %w", err)
		}
		logger.Info("Created artifact fileserver deployment", "volumes", len(volumes))
	} else {
		return err
	}

	// Create Service
	service := &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: namespace,
		},
		Spec: corev1.ServiceSpec{
			Selector: map[string]string{"app": name},
			Ports: []corev1.ServicePort{
				{
					Name:       "http",
					Port:       8080,
					TargetPort: intstr.FromInt(8080),
					Protocol:   corev1.ProtocolTCP,
				},
			},
		},
	}

	if err := ctrl.SetControllerReference(platform, service, r.Scheme); err != nil {
		return fmt.Errorf("failed to set owner reference on service: %w", err)
	}

	existingSvc := &corev1.Service{}
	if err := r.Get(ctx, client.ObjectKeyFromObject(service), existingSvc); err == nil {
		service.SetResourceVersion(existingSvc.GetResourceVersion())
		service.Spec.ClusterIP = existingSvc.Spec.ClusterIP
		if err := r.Update(ctx, service); err != nil {
			return fmt.Errorf("failed to update artifact fileserver service: %w", err)
		}
	} else if apierrors.IsNotFound(err) {
		if err := r.Create(ctx, service); err != nil {
			return fmt.Errorf("failed to create artifact fileserver service: %w", err)
		}
	} else {
		return err
	}

	// Create Route
	route := &unstructured.Unstructured{}
	route.SetGroupVersionKind(schema.GroupVersionKind{
		Group:   "route.openshift.io",
		Version: "v1",
		Kind:    "Route",
	})
	route.SetName(name)
	route.SetNamespace(namespace)

	routeSpec := map[string]interface{}{
		"to": map[string]interface{}{
			"kind": "Service",
			"name": name,
		},
		"port": map[string]interface{}{
			"targetPort": "http",
		},
		"tls": map[string]interface{}{
			"termination": "edge",
		},
	}

	if err := unstructured.SetNestedMap(route.Object, routeSpec, "spec"); err != nil {
		return fmt.Errorf("failed to set route spec: %w", err)
	}

	if err := ctrl.SetControllerReference(platform, route, r.Scheme); err != nil {
		return fmt.Errorf("failed to set owner reference on route: %w", err)
	}

	existingRoute := &unstructured.Unstructured{}
	existingRoute.SetGroupVersionKind(route.GroupVersionKind())
	if err := r.Get(ctx, client.ObjectKeyFromObject(route), existingRoute); err == nil {
		route.SetResourceVersion(existingRoute.GetResourceVersion())
		if err := r.Update(ctx, route); err != nil {
			return fmt.Errorf("failed to update artifact fileserver route: %w", err)
		}
	} else if apierrors.IsNotFound(err) {
		if err := r.Create(ctx, route); err != nil {
			return fmt.Errorf("failed to create artifact fileserver route: %w", err)
		}
	} else {
		return err
	}

	return nil
}

func (r *DisconnectedPlatformReconciler) ensureImportScriptConfigMap(ctx context.Context) error {
	data := map[string]string{
		"import-airgap-architect.sh": scripts.ImportAirgapArchitectScript,
	}
	for filename, content := range scripts.BundledCRDs {
		data[filename] = content
	}

	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "airgap-architect-import-script",
			Namespace: architectNamespace,
		},
		Data: data,
	}

	existing := &corev1.ConfigMap{}
	if err := r.Get(ctx, client.ObjectKeyFromObject(cm), existing); err == nil {
		needsUpdate := existing.Data["import-airgap-architect.sh"] != scripts.ImportAirgapArchitectScript
		if !needsUpdate {
			for k, v := range scripts.BundledCRDs {
				if existing.Data[k] != v {
					needsUpdate = true
					break
				}
			}
		}
		if needsUpdate {
			existing.Data = cm.Data
			return r.Update(ctx, existing)
		}
		return nil
	} else if apierrors.IsNotFound(err) {
		return r.Create(ctx, cm)
	} else {
		return err
	}
}

func (r *DisconnectedPlatformReconciler) SetupWithManager(mgr ctrl.Manager) error {
	b := ctrl.NewControllerManagedBy(mgr).
		For(&mirrorv1.DisconnectedPlatform{}).
		Owns(&unstructured.Unstructured{Object: map[string]interface{}{
			"apiVersion": "apps/v1",
			"kind":       "Deployment",
		}}).
		Owns(&unstructured.Unstructured{Object: map[string]interface{}{
			"apiVersion": "v1",
			"kind":       "Service",
		}}).
		Owns(&unstructured.Unstructured{Object: map[string]interface{}{
			"apiVersion": "route.openshift.io/v1",
			"kind":       "Route",
		}})

	if r.TektonAvailable {
		b = b.Owns(&unstructured.Unstructured{Object: map[string]interface{}{
			"apiVersion": "tekton.dev/v1",
			"kind":       "Pipeline",
		}})

		taskRunGVK := &unstructured.Unstructured{}
		taskRunGVK.SetGroupVersionKind(schema.GroupVersionKind{
			Group: "tekton.dev", Version: "v1", Kind: "TaskRun",
		})
		b = b.Watches(taskRunGVK, &taskRunEventHandler{client: r.Client})
	}

	proxyGVK := &unstructured.Unstructured{}
	proxyGVK.SetGroupVersionKind(schema.GroupVersionKind{
		Group: "config.openshift.io", Version: "v1", Kind: "Proxy",
	})

	return b.
		Watches(proxyGVK, &proxyEventHandler{client: r.Client}).
		Watches(&corev1.Secret{}, &secretEventHandler{client: r.Client}).
		Watches(&mirrorv1.CollectionPipeline{}, &collectionPipelineEventHandler{client: r.Client}).
		Watches(&corev1.Node{}, &nodeEventHandler{client: r.Client}).
		Complete(r)
}
