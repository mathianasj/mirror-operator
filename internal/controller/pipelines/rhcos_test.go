package pipelines

import (
	"strings"
	"testing"
)

func TestRegistryV2ManifestURL(t *testing.T) {
	tests := []struct {
		name       string
		host       string
		path       string
		repository string
		tag        string
		want       string
	}{
		{
			name:       "host-only registry",
			host:       "registry.example.com",
			path:       "",
			repository: "rhcos-server",
			tag:        "4.18",
			want:       "https://registry.example.com/v2/rhcos-server/manifests/4.18",
		},
		{
			name:       "registry with single path component",
			host:       "registry.example.com",
			path:       "org",
			repository: "rhcos-server",
			tag:        "4.18",
			want:       "https://registry.example.com/v2/org/rhcos-server/manifests/4.18",
		},
		{
			name:       "registry with multi-level path",
			host:       "registry.example.com",
			path:       "org/team",
			repository: "rhcos-server",
			tag:        "4.18",
			want:       "https://registry.example.com/v2/org/team/rhcos-server/manifests/4.18",
		},
		{
			name:       "registry with port",
			host:       "registry.example.com:5000",
			path:       "",
			repository: "rhcos-server",
			tag:        "4.16",
			want:       "https://registry.example.com:5000/v2/rhcos-server/manifests/4.16",
		},
		{
			name:       "registry with port and path",
			host:       "registry.example.com:5000",
			path:       "myorg",
			repository: "rhcos-server",
			tag:        "4.17",
			want:       "https://registry.example.com:5000/v2/myorg/rhcos-server/manifests/4.17",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := RegistryV2ManifestURL(tt.host, tt.path, tt.repository, tt.tag)
			if got != tt.want {
				t.Errorf("RegistryV2ManifestURL(%q, %q, %q, %q) =\n  %q\nwant:\n  %q",
					tt.host, tt.path, tt.repository, tt.tag, got, tt.want)
			}
		})
	}
}

func TestDownloadRHCOSTask(t *testing.T) {
	task := DownloadRHCOSTask("registry.access.redhat.com/ubi9:latest")

	name, ok := task["name"].(string)
	if !ok || name != "download-rhcos-images" {
		t.Errorf("task name = %v, want download-rhcos-images", task["name"])
	}

	taskSpec, ok := task["taskSpec"].(map[string]interface{})
	if !ok {
		t.Fatal("taskSpec missing or wrong type")
	}
	steps, ok := taskSpec["steps"].([]map[string]interface{})
	if !ok || len(steps) == 0 {
		t.Fatal("steps missing or empty")
	}

	image, ok := steps[0]["image"].(string)
	if !ok || image != "registry.access.redhat.com/ubi9:latest" {
		t.Errorf("step image = %q, want registry.access.redhat.com/ubi9:latest", image)
	}

	workspaces, ok := task["workspaces"].([]map[string]interface{})
	if !ok || len(workspaces) != 2 {
		t.Errorf("expected 2 workspaces, got %d", len(workspaces))
	}
}

func TestDownloadRHCOSScript_UsesRegistryHostPathSeparation(t *testing.T) {
	script := downloadRHCOSScript()

	if !strings.Contains(script, `REGISTRY_HOST=$(echo "$INTERMEDIATE_REGISTRY" | cut -d/ -f1)`) {
		t.Error("script does not extract REGISTRY_HOST from INTERMEDIATE_REGISTRY")
	}
	if !strings.Contains(script, `REGISTRY_PATH=$(echo "$INTERMEDIATE_REGISTRY" | cut -sd/ -f2-)`) {
		t.Error("script does not extract REGISTRY_PATH from INTERMEDIATE_REGISTRY")
	}
	if !strings.Contains(script, `"https://${REGISTRY_HOST}/v2/${REGISTRY_PATH:+${REGISTRY_PATH}/}rhcos-server/manifests/${RHCOS_VERSION}"`) {
		t.Error("script does not use correct V2 manifest URL with host/path separation")
	}
	if strings.Contains(script, `"https://${INTERMEDIATE_REGISTRY}/v2/rhcos-server/manifests/`) {
		t.Error("script still uses broken URL pattern with INTERMEDIATE_REGISTRY directly in V2 path")
	}
}

func TestBuildRHCOSServerTask(t *testing.T) {
	task := BuildRHCOSServerTask()

	name, ok := task["name"].(string)
	if !ok || name != "build-rhcos-server" {
		t.Errorf("task name = %v, want build-rhcos-server", task["name"])
	}

	runAfter, ok := task["runAfter"].([]string)
	if !ok || len(runAfter) != 1 || runAfter[0] != "download-rhcos-images" {
		t.Errorf("runAfter = %v, want [download-rhcos-images]", task["runAfter"])
	}

	taskSpec, ok := task["taskSpec"].(map[string]interface{})
	if !ok {
		t.Fatal("taskSpec missing or wrong type")
	}
	steps, ok := taskSpec["steps"].([]map[string]interface{})
	if !ok || len(steps) == 0 {
		t.Fatal("steps missing or empty")
	}

	image, ok := steps[0]["image"].(string)
	if !ok || image != "quay.io/buildah/stable:latest" {
		t.Errorf("step image = %q, want quay.io/buildah/stable:latest", image)
	}
}

func TestBuildRHCOSServerScript_UsesRegistryHostPathSeparation(t *testing.T) {
	script := buildRHCOSServerScript()

	if !strings.Contains(script, `REGISTRY_HOST=$(echo "$INTERMEDIATE_REGISTRY" | cut -d/ -f1)`) {
		t.Error("script does not extract REGISTRY_HOST")
	}
	if !strings.Contains(script, `REGISTRY_PATH=$(echo "$INTERMEDIATE_REGISTRY" | cut -sd/ -f2-)`) {
		t.Error("script does not extract REGISTRY_PATH")
	}
	if !strings.Contains(script, `"https://${REGISTRY_HOST}/v2/${REGISTRY_PATH:+${REGISTRY_PATH}/}rhcos-server/manifests/${RHCOS_VERSION}"`) {
		t.Error("script does not use correct V2 manifest URL")
	}
}

// TestDownloadRHCOSScript_PinnedVersion verifies that the download script
// uses OCP release metadata to select a pinned RHCOS version rather than
// unconditionally hitting the unpinned latest/ channel (issue #142).
func TestDownloadRHCOSScript_PinnedVersion(t *testing.T) {
	script := downloadRHCOSScript()

	// The script must NOT hardcode /latest as the only URL path.
	if strings.Contains(script, `rhcos/${RHCOS_VERSION}/latest"`) &&
		!strings.Contains(script, `rhcos/${RHCOS_VERSION}/${OC_VERSION}`) &&
		!strings.Contains(script, "release.txt") {
		t.Error("script uses hardcoded /latest URL without first trying a pinned version — " +
			"must attempt OC_VERSION-specific directory or read release.txt before falling back to latest/")
	}

	// The script must attempt to discover the pinned RHCOS version from OCP
	// release metadata before falling back to latest/.
	hasPinnedAttempt := strings.Contains(script, "release.txt") ||
		strings.Contains(script, `rhcos/${RHCOS_VERSION}/${OC_VERSION}`) ||
		strings.Contains(script, "machine-os")
	if !hasPinnedAttempt {
		t.Error("script does not attempt to discover pinned RHCOS version from OCP release metadata; " +
			"must consult release.txt or use OC_VERSION-specific directory path")
	}

	// When latest/ is used, it must be a fallback, not the primary path.
	// Acceptable: contains "latest" only after a pinned-version attempt.
	latestIdx := strings.Index(script, "/latest")
	pinnedIdx := strings.Index(script, "release.txt")
	if pinnedIdx == -1 {
		pinnedIdx = strings.Index(script, `/${OC_VERSION}`)
	}
	if latestIdx != -1 && pinnedIdx != -1 && latestIdx < pinnedIdx {
		t.Error("script uses latest/ before attempting the pinned OCP version directory or reading release.txt; " +
			"pinned version discovery must come first")
	}
}

func TestRegistryExistsCheckSnippet_AuthLookup(t *testing.T) {
	snippet := registryExistsCheckSnippet()

	lookups := []string{
		"host",
		"'${INTERMEDIATE_REGISTRY}'",
		"'https://' + host",
		"'https://${INTERMEDIATE_REGISTRY}'",
	}
	for _, lookup := range lookups {
		if !strings.Contains(snippet, lookup) {
			t.Errorf("auth lookup snippet missing check for %s", lookup)
		}
	}
}

func TestDownloadRHCOSScript_UsesCorrectFilenames(t *testing.T) {
	script := downloadRHCOSScript()

	// Script now discovers filenames from sha256sum.txt so it handles both
	// 4.18-style (rhcos-live.x86_64.iso) and 4.20-style (rhcos-live-iso.x86_64.iso)
	// naming conventions without hardcoding either.
	if !strings.Contains(script, "sha256sum.txt") {
		t.Error("script should discover ISO filename from sha256sum.txt")
	}
	if !strings.Contains(script, `grep 'live'`) {
		t.Error("script should grep for 'live' ISO in sha256sum.txt")
	}
	if !strings.Contains(script, `grep 'rootfs'`) {
		t.Error("script should grep for rootFS image in sha256sum.txt")
	}
	if strings.Contains(script, `${RHCOS_VERSION}.0-x86_64-live-iso`) {
		t.Error("script still uses hardcoded .0 patch version fallback")
	}
}

func TestDownloadRHCOSScript_DiscoverVersionedFilename(t *testing.T) {
	script := downloadRHCOSScript()

	// Filename discovery is now done via sha256sum.txt, not rhcos-id.txt
	if !strings.Contains(script, "sha256sum.txt") {
		t.Error("script should use sha256sum.txt for filename discovery")
	}
}

func TestBuildRHCOSServerScript_UsesBuildahBud(t *testing.T) {
	script := buildRHCOSServerScript()

	if !strings.Contains(script, "buildah bud") {
		t.Error("script should use 'buildah bud' with an inline Containerfile")
	}
	if !strings.Contains(script, "/var/tmp/Containerfile") {
		t.Error("Containerfile must be written to /var/tmp (emptyDir-backed) not on the PVC workspace")
	}
	if !strings.Contains(script, "--storage-driver=vfs") {
		t.Error("buildah bud must pass --storage-driver=vfs")
	}
	if !strings.Contains(script, "--isolation=chroot") {
		t.Error("buildah bud must pass --isolation=chroot")
	}
	if !strings.Contains(script, `--build-arg BASE_IMAGE="$BASE_IMAGE"`) {
		t.Error("buildah bud must pass the base image via --build-arg")
	}
	if strings.Contains(script, "--context") {
		t.Error("buildah bud does not support --context; build context must be a positional argument")
	}
}

func TestBuildRHCOSServerTask_HasEmptyDirVolumes(t *testing.T) {
	task := BuildRHCOSServerTask()
	taskSpec, _ := task["taskSpec"].(map[string]interface{})
	volumes, _ := taskSpec["volumes"].([]map[string]interface{})

	names := map[string]bool{}
	for _, v := range volumes {
		name, _ := v["name"].(string)
		names[name] = true
		if _, hasEmptyDir := v["emptyDir"]; !hasEmptyDir {
			t.Errorf("volume %q should be an emptyDir", name)
		}
	}
	for _, required := range []string{"varlibcontainers", "vartmp"} {
		if !names[required] {
			t.Errorf("taskSpec missing required emptyDir volume %q", required)
		}
	}

	steps, _ := taskSpec["steps"].([]map[string]interface{})
	if len(steps) == 0 {
		t.Fatal("no steps in task")
	}
	mounts, _ := steps[0]["volumeMounts"].([]map[string]interface{})
	mountPaths := map[string]bool{}
	for _, m := range mounts {
		mp, _ := m["mountPath"].(string)
		mountPaths[mp] = true
	}
	for _, required := range []string{"/var/lib/containers", "/var/tmp"} {
		if !mountPaths[required] {
			t.Errorf("build-and-push step missing volumeMount at %q", required)
		}
	}
}

func TestDownloadAndBuildScripts_HaveConsistentRegistryCheck(t *testing.T) {
	downloadScript := downloadRHCOSScript()
	buildScript := buildRHCOSServerScript()

	urlPattern := `"https://${REGISTRY_HOST}/v2/${REGISTRY_PATH:+${REGISTRY_PATH}/}rhcos-server/manifests/${RHCOS_VERSION}"`
	if !strings.Contains(downloadScript, urlPattern) {
		t.Error("download script missing correct V2 URL pattern")
	}
	if !strings.Contains(buildScript, urlPattern) {
		t.Error("build script missing correct V2 URL pattern")
	}
}
