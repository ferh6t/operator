# Image URL to use all building/pushing image targets
IMG ?= controller:latest
# YEAR defines the year value used for substituting the YEAR placeholder in the boilerplate header.
YEAR ?= $(shell date +%Y)

# Get the currently used golang install path (in GOPATH/bin, unless GOBIN is set)
ifeq (,$(shell go env GOBIN))
GOBIN=$(shell go env GOPATH)/bin
else
GOBIN=$(shell go env GOBIN)
endif

# CONTAINER_TOOL defines the container tool to be used for building images.
# Be aware that the target commands are only tested with Docker which is
# scaffolded by default. However, you might want to replace it to use other
# tools. (i.e. podman)
CONTAINER_TOOL ?= docker

# Setting SHELL to bash allows bash commands to be executed by recipes.
# Options are set to exit when a recipe line exits non-zero or a piped command fails.
SHELL = /usr/bin/env bash -o pipefail
.SHELLFLAGS = -ec

.PHONY: all
all: build

##@ General

# The help target prints out all targets with their descriptions organized
# beneath their categories. The categories are represented by '##@' and the
# target descriptions by '##'. The awk command is responsible for reading the
# entire set of makefiles included in this invocation, looking for lines of the
# file as xyz: ## something, and then pretty-format the target and help. Then,
# if there's a line with ##@ something, that gets pretty-printed as a category.
# More info on the usage of ANSI control characters for terminal formatting:
# https://en.wikipedia.org/wiki/ANSI_escape_code#SGR_parameters
# More info on the awk command:
# http://linuxcommand.org/lc3_adv_awk.php

.PHONY: help
help: ## Display this help.
	@awk 'BEGIN {FS = ":.*##"; printf "\nUsage:\n  make \033[36m<target>\033[0m\n"} /^[a-zA-Z_0-9-]+:.*?##/ { printf "  \033[36m%-15s\033[0m %s\n", $$1, $$2 } /^##@/ { printf "\n\033[1m%s\033[0m\n", substr($$0, 5) } ' $(MAKEFILE_LIST)

##@ Development

.PHONY: manifests
manifests: controller-gen ## Generate WebhookConfiguration, ClusterRole and CustomResourceDefinition objects.
	"$(CONTROLLER_GEN)" rbac:roleName=manager-role crd webhook paths="./..." output:crd:artifacts:config=config/crd/bases

.PHONY: generate
generate: controller-gen ## Generate code containing DeepCopy, DeepCopyInto, and DeepCopyObject method implementations.
	"$(CONTROLLER_GEN)" object:headerFile="hack/boilerplate.go.txt",year=$(YEAR) paths="./..."

.PHONY: fmt
fmt: ## Run go fmt against code.
	go fmt ./...

.PHONY: vet
vet: ## Run go vet against code.
	go vet ./...

.PHONY: test
test: manifests generate fmt vet setup-envtest ## Run tests.
	KUBEBUILDER_ASSETS="$(shell "$(ENVTEST)" use $(ENVTEST_K8S_VERSION) --bin-dir "$(LOCALBIN)" -p path)" go test $$(go list ./... | grep -v /e2e) -coverprofile cover.out

# TODO(user): To use a different vendor for e2e tests, modify the setup under 'tests/e2e'.
# The default setup assumes Kind is pre-installed and builds/loads the Manager Docker image locally.
# kubectl kuberc is disabled by default for test isolation; enable with:
# - KUBECTL_KUBERC=true
# CertManager is installed by default; skip with:
# - CERT_MANAGER_INSTALL_SKIP=true
KIND_CLUSTER ?= operator-test-e2e

.PHONY: setup-test-e2e
setup-test-e2e: ## Set up a Kind cluster for e2e tests if it does not exist
	@command -v $(KIND) >/dev/null 2>&1 || { \
		echo "Kind is not installed. Please install Kind manually."; \
		exit 1; \
	}
	@case "$$($(KIND) get clusters)" in \
		*"$(KIND_CLUSTER)"*) \
			echo "Kind cluster '$(KIND_CLUSTER)' already exists. Skipping creation." ;; \
		*) \
			echo "Creating Kind cluster '$(KIND_CLUSTER)'..."; \
			$(KIND) create cluster --name $(KIND_CLUSTER) ;; \
	esac

.PHONY: test-e2e
test-e2e: setup-test-e2e manifests generate fmt vet ## Run the e2e tests. Expected an isolated environment using Kind.
	KIND=$(KIND) KIND_CLUSTER=$(KIND_CLUSTER) go test -tags=e2e ./test/e2e/ -v -ginkgo.v
	$(MAKE) cleanup-test-e2e

.PHONY: cleanup-test-e2e
cleanup-test-e2e: ## Tear down the Kind cluster used for e2e tests
	@$(KIND) delete cluster --name $(KIND_CLUSTER)

.PHONY: lint
lint: golangci-lint ## Run golangci-lint linter
	"$(GOLANGCI_LINT)" run

.PHONY: lint-fix
lint-fix: golangci-lint ## Run golangci-lint linter and perform fixes
	"$(GOLANGCI_LINT)" run --fix

.PHONY: lint-config
lint-config: golangci-lint ## Verify golangci-lint linter configuration
	"$(GOLANGCI_LINT)" config verify

##@ Build

.PHONY: build
build: manifests generate fmt vet ## Build manager binary.
	go build -o bin/manager cmd/main.go

.PHONY: run
run: manifests generate fmt vet ## Run a controller from your host.
	go run ./cmd/main.go

# If you wish to build the manager image targeting other platforms you can use the --platform flag.
# (i.e. docker build --platform linux/arm64). However, you must enable docker buildKit for it.
# More info: https://docs.docker.com/develop/develop-images/build_enhancements/
# Override BASE_IMAGE to build from another registry, e.g.
# make docker-build IMG=<img> BASE_IMAGE=docker.io/library/golang:1.26
.PHONY: docker-build
docker-build: ## Build docker image with the manager.
	$(CONTAINER_TOOL) build $(if $(BASE_IMAGE),--build-arg BASE_IMAGE=$(BASE_IMAGE)) -t ${IMG} .

.PHONY: docker-push
docker-push: ## Push docker image with the manager.
	$(CONTAINER_TOOL) push ${IMG}

# PLATFORMS defines the target platforms for the manager image be built to provide support to multiple
# architectures. (i.e. make docker-buildx IMG=myregistry/mypoperator:0.0.1). To use this option you need to:
# - be able to use docker buildx. More info: https://docs.docker.com/build/buildx/
# - have enabled BuildKit. More info: https://docs.docker.com/develop/develop-images/build_enhancements/
# - be able to push the image to your registry (i.e. if you do not set a valid value via IMG=<myregistry/image:<tag>> then the export will fail)
# To adequately provide solutions that are compatible with multiple platforms, you should consider using this option.
PLATFORMS ?= linux/arm64,linux/amd64,linux/s390x,linux/ppc64le
.PHONY: docker-buildx
docker-buildx: ## Build and push docker image for the manager for cross-platform support
	# copy existing Dockerfile and insert --platform=${BUILDPLATFORM} into Dockerfile.cross, and preserve the original Dockerfile
	sed -e '1 s/\(^FROM\)/FROM --platform=\$$\{BUILDPLATFORM\}/; t' -e ' 1,// s//FROM --platform=\$$\{BUILDPLATFORM\}/' Dockerfile > Dockerfile.cross
	- $(CONTAINER_TOOL) buildx create --name operator-builder
	$(CONTAINER_TOOL) buildx use operator-builder
	- $(CONTAINER_TOOL) buildx build --push --platform=$(PLATFORMS) $(if $(BASE_IMAGE),--build-arg BASE_IMAGE=$(BASE_IMAGE)) --tag ${IMG} -f Dockerfile.cross .
	- $(CONTAINER_TOOL) buildx rm operator-builder
	rm Dockerfile.cross

.PHONY: build-installer
build-installer: manifests generate kustomize ## Generate a consolidated YAML with CRDs and deployment.
	mkdir -p dist
	cd config/manager && "$(KUSTOMIZE)" edit set image controller=${IMG}
	"$(KUSTOMIZE)" build config/default > dist/install.yaml

##@ Deployment

ifndef ignore-not-found
  ignore-not-found = false
endif

.PHONY: install
install: manifests kustomize ## Install CRDs into the K8s cluster specified in ~/.kube/config.
	@out="$$( "$(KUSTOMIZE)" build config/crd 2>/dev/null || true )"; \
	if [ -n "$$out" ]; then echo "$$out" | "$(KUBECTL)" apply -f -; else echo "No CRDs to install; skipping."; fi

.PHONY: uninstall
uninstall: manifests kustomize ## Uninstall CRDs from the K8s cluster specified in ~/.kube/config. Call with ignore-not-found=true to ignore resource not found errors during deletion.
	@out="$$( "$(KUSTOMIZE)" build config/crd 2>/dev/null || true )"; \
	if [ -n "$$out" ]; then echo "$$out" | "$(KUBECTL)" delete --ignore-not-found=$(ignore-not-found) -f -; else echo "No CRDs to delete; skipping."; fi

.PHONY: deploy
deploy: manifests kustomize ## Deploy controller to the K8s cluster specified in ~/.kube/config.
	cd config/manager && "$(KUSTOMIZE)" edit set image controller=${IMG}
	"$(KUSTOMIZE)" build config/default | "$(KUBECTL)" apply -f -

.PHONY: undeploy
undeploy: kustomize ## Undeploy controller from the K8s cluster specified in ~/.kube/config. Call with ignore-not-found=true to ignore resource not found errors during deletion.
	"$(KUSTOMIZE)" build config/default | "$(KUBECTL)" delete --ignore-not-found=$(ignore-not-found) -f -

# The controller must still run while PostgresClusters are deleted: its
# finalizer stops the pods and removes the ConfigMaps Patroni created. So the
# clusters go first, then the controller.
.PHONY: undeploypg
undeploypg: kustomize ## Delete every PostgresCluster (and its data), then undeploy the controller. Start again from scratch.
	@if ! "$(KUBECTL)" get crd postgresclusters.webapp.ferh6t.github.io >/dev/null 2>&1; then \
		echo "CRDs are not installed: no PostgresClusters to delete"; \
	else \
		"$(KUBECTL)" -n operator-system rollout status deploy/operator-controller-manager --timeout=60s >/dev/null 2>&1 || \
			{ echo "The controller is not running, and it must run to clean up PostgresClusters."; \
			  echo "Run 'make deploy IMG=<image>' first, then 'make undeploypg' again."; exit 1; }; \
		echo "Deleting PostgresClusters"; \
		"$(KUBECTL)" delete postgresclusters --all -A --ignore-not-found --timeout=5m; \
	fi
	$(MAKE) undeploy ignore-not-found=true

## PostgreSQL image
PG_VERSION ?= 16
DB_IMG ?= operator-postgres
K3D_CLUSTER ?= operator

.PHONY: db-image
db-image: ## Build the PostgreSQL + Patroni image ($(DB_IMG):$(PG_VERSION)) and load it into the k3d cluster. PG_VERSION=14..17.
	$(CONTAINER_TOOL) build -t $(DB_IMG):$(PG_VERSION) --build-arg PG_VERSION=$(PG_VERSION) images/postgres
	@if command -v k3d >/dev/null && k3d cluster get $(K3D_CLUSTER) >/dev/null 2>&1; then \
		k3d image import $(DB_IMG):$(PG_VERSION) -c $(K3D_CLUSTER); \
	else \
		echo "No k3d cluster $(K3D_CLUSTER): push $(DB_IMG):$(PG_VERSION) to a registry your cluster can pull from"; \
	fi

.PHONY: scale
scale: ## Change the number of members of a PostgresCluster. REPLICAS=5, CLUSTER=pg, NAMESPACE=default.
	@test -n "$(REPLICAS)" || { echo "Set REPLICAS, e.g. make scale REPLICAS=5"; exit 1; }
	@ns="$(or $(NAMESPACE),default)"; name="$(or $(CLUSTER),pg)"; \
	"$(KUBECTL)" -n "$$ns" scale postgrescluster "$$name" --replicas=$(REPLICAS) && \
	echo "Scaling $$ns/$$name to $(REPLICAS) members. Watch it with: kubectl -n $$ns get pgc $$name -w"

.PHONY: k3d-deploy
k3d-deploy: ## Build and deploy the current operator and CRDs to the active local k3d cluster.
	@test "$$("$(KUBECTL)" config current-context)" = "k3d-$(K3D_CLUSTER)" || { echo "Select context k3d-$(K3D_CLUSTER) first"; exit 1; }
	@image="operator:dev-$$(date +%s)"; \
	$(MAKE) docker-build IMG="$$image"; \
	k3d image import "$$image" -c "$(K3D_CLUSTER)"; \
	$(MAKE) deploy IMG="$$image"; \
	"$(KUBECTL)" -n operator-system rollout status deploy/operator-controller-manager --timeout=180s

##@ PostgreSQL connection limits

.PHONY: apply-max-connections
apply-max-connections: ## Set MAX_CONNECTIONS=300 or use the YAML default. CLUSTER=pg, NAMESPACE=default, DRY_RUN=1.
	@limit="$${MAX_CONNECTIONS-$$(awk '$$1 == "maxConnections:" {print $$2}' config/samples/pg-max-connections.yml)}"; \
	[[ "$$limit" =~ ^[1-9][0-9]{1,4}$$ ]] && (( limit >= 25 && limit <= 10000 )) || \
		{ echo "MAX_CONNECTIONS must be an integer from 25 to 10000" >&2; exit 1; }; \
	"$(KUBECTL)" -n "$(or $(NAMESPACE),default)" patch pgc "$(or $(CLUSTER),pg)" \
		--type=merge --field-manager=pg-connections -p '{"spec":{"maxConnections":'$$limit'}}' \
		$(if $(filter 1,$(DRY_RUN)),--dry-run=server) \
		-o jsonpath='Requested maxConnections: {.spec.maxConnections}{"\n"}'
	@echo "The controller restarts affected members automatically. Monitor with make check-max-connections."

.PHONY: check-max-connections
check-max-connections: ## Show requested, Patroni and effective limits for each PostgreSQL member.
	@name="$(or $(CLUSTER),pg)"; ns="$(or $(NAMESPACE),default)"; \
	k() { "$(KUBECTL)" -n "$$ns" "$$@"; }; \
	k get pgc "$$name" -o jsonpath='Requested: {.spec.maxConnections}{"\n"}'; \
	primary=$$(k get pgc "$$name" -o jsonpath='{.status.primary}'); \
	test -n "$$primary" || { echo "No primary available"; exit 1; }; \
	config=$$(k exec "$$primary" -- patronictl -c /etc/patroni/patroni.yml show-config "$$name"); \
	echo "$$config" | awk '/^[[:space:]]*max_connections:/ {v=$$2} END {print "Patroni:", v ? v : "unset"}'; \
	members=$$(k get pgc "$$name" -o jsonpath='{.status.members[*].name}'); \
	for member in $$members; do \
		printf '%s: ' "$$member"; \
		k exec "$$member" -- psql -U postgres -Atc 'SHOW max_connections'; \
	done

##@ PostgreSQL operations

.PHONY: db-forward
db-forward: ## Make the primary of a PostgresCluster reachable on localhost (pgAdmin, psql). CLUSTER=pg, NAMESPACE=default, PORT=15432.
	@ns="$(or $(NAMESPACE),default)"; name="$(or $(CLUSTER),pg)"; port="$(or $(PORT),15432)"; \
	echo "PostgreSQL primary of $$ns/$$name on localhost:$$port (user postgres). Password:"; \
	echo "  kubectl -n $$ns get secret $$name-credentials -o jsonpath='{.data.password}' | base64 -d"; \
	echo "Press Ctrl+C to stop. After a failover, run this again."; \
	"$(KUBECTL)" -n "$$ns" port-forward --address 127.0.0.1,::1 svc/"$$name"-primary "$$port":5432

.PHONY: switchover
switchover: ## Move the primary of a PostgresCluster to another member. CLUSTER=pg (default), CANDIDATE=pg-q3w8p (default: Patroni picks), CHECK_ONLY=1 to only show the cluster.
	@CHECK_ONLY="$(CHECK_ONLY)" KUBECTL="$(KUBECTL)" hack/switchover.sh "$(or $(CLUSTER),pg)" "$(CANDIDATE)"

.PHONY: apply-postgrescluster-sample
apply-postgrescluster-sample: ## Apply the PostgresCluster sample. Build its image first with make db-image.
	"$(KUBECTL)" apply -f config/samples/webapp_v1_postgrescluster.yaml

##@ Dependencies

## Location to install dependencies to
LOCALBIN ?= $(shell pwd)/bin
$(LOCALBIN):
	mkdir -p "$(LOCALBIN)"

## Tool Binaries
KUBECTL ?= kubectl
KIND ?= kind
KUSTOMIZE ?= $(LOCALBIN)/kustomize
CONTROLLER_GEN ?= $(LOCALBIN)/controller-gen
ENVTEST ?= $(LOCALBIN)/setup-envtest
GOLANGCI_LINT = $(LOCALBIN)/golangci-lint

## Tool Versions
KUSTOMIZE_VERSION ?= v5.8.1
CONTROLLER_TOOLS_VERSION ?= v0.22.0

#ENVTEST_VERSION is the controller-runtime version to use for setup-envtest, derived from go.mod
ENVTEST_VERSION ?= $(shell v='$(call gomodver,sigs.k8s.io/controller-runtime)'; \
  [ -n "$$v" ] || { echo "Set ENVTEST_VERSION manually (controller-runtime replace has no tag)" >&2; exit 1; }; \
  printf '%s\n' "$$v")

#ENVTEST_K8S_VERSION is the version of Kubernetes to use for setting up ENVTEST binaries (i.e. 1.31)
ENVTEST_K8S_VERSION ?= $(shell v='$(call gomodver,k8s.io/api)'; \
  [ -n "$$v" ] || { echo "Set ENVTEST_K8S_VERSION manually (k8s.io/api replace has no tag)" >&2; exit 1; }; \
  printf '%s\n' "$$v" | sed -E 's/^v?[0-9]+\.([0-9]+).*/1.\1/')

GOLANGCI_LINT_VERSION ?= v2.13.1
.PHONY: kustomize
kustomize: $(KUSTOMIZE) ## Download kustomize locally if necessary.
$(KUSTOMIZE): $(LOCALBIN)
	$(call go-install-tool,$(KUSTOMIZE),sigs.k8s.io/kustomize/kustomize/v5,$(KUSTOMIZE_VERSION))

.PHONY: controller-gen
controller-gen: $(CONTROLLER_GEN) ## Download controller-gen locally if necessary.
$(CONTROLLER_GEN): $(LOCALBIN)
	$(call go-install-tool,$(CONTROLLER_GEN),sigs.k8s.io/controller-tools/cmd/controller-gen,$(CONTROLLER_TOOLS_VERSION))

.PHONY: setup-envtest
setup-envtest: envtest ## Download the binaries required for ENVTEST in the local bin directory.
	@echo "Setting up envtest binaries for Kubernetes version $(ENVTEST_K8S_VERSION)..."
	@"$(ENVTEST)" use $(ENVTEST_K8S_VERSION) --bin-dir "$(LOCALBIN)" -p path || { \
		echo "Error: Failed to set up envtest binaries for version $(ENVTEST_K8S_VERSION)."; \
		exit 1; \
	}

.PHONY: envtest
envtest: $(ENVTEST) ## Download setup-envtest locally if necessary.
$(ENVTEST): $(LOCALBIN)
	$(call go-install-tool,$(ENVTEST),sigs.k8s.io/controller-runtime/tools/setup-envtest,$(ENVTEST_VERSION))

.PHONY: golangci-lint
golangci-lint: $(GOLANGCI_LINT) ## Download golangci-lint locally if necessary.
$(GOLANGCI_LINT): $(LOCALBIN)
	$(call go-install-tool,$(GOLANGCI_LINT),github.com/golangci/golangci-lint/v2/cmd/golangci-lint,$(GOLANGCI_LINT_VERSION))
	@test -f .custom-gcl.yml && { \
		echo "Building custom golangci-lint with plugins..." && \
		$(GOLANGCI_LINT) custom --destination $(LOCALBIN) --name golangci-lint-custom && \
		mv -f $(LOCALBIN)/golangci-lint-custom $(GOLANGCI_LINT); \
	} || true

# go-install-tool will 'go install' any package with custom target and name of binary, if it doesn't exist
# $1 - target path with name of binary
# $2 - package url which can be installed
# $3 - specific version of package
define go-install-tool
@[ -f "$(1)-$(3)" ] && [ "$$(readlink -- "$(1)" 2>/dev/null)" = "$(1)-$(3)" ] || { \
set -e; \
package=$(2)@$(3) ;\
echo "Downloading $${package}" ;\
rm -f "$(1)" ;\
GOBIN="$(LOCALBIN)" go install $${package} ;\
mv "$(LOCALBIN)/$$(basename "$(1)")" "$(1)-$(3)" ;\
} ;\
ln -sf "$$(realpath "$(1)-$(3)")" "$(1)"
endef

define gomodver
$(shell go list -m -f '{{if .Replace}}{{.Replace.Version}}{{else}}{{.Version}}{{end}}' $(1) 2>/dev/null)
endef
