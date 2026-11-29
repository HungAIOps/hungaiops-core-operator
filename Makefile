IMG ?= controller:latest
CONTROLLER_GEN ?= go run sigs.k8s.io/controller-tools/cmd/controller-gen@v0.16.5
ENVTEST ?= go run sigs.k8s.io/controller-runtime/tools/setup-envtest@release-0.19
ENVTEST_K8S_VERSION ?= 1.31.x

.PHONY: generate manifests fmt lint vet test docker-build deploy

generate:
	$(CONTROLLER_GEN) object:headerFile="hack/boilerplate.go.txt" paths="./..."

manifests:
	$(CONTROLLER_GEN) crd rbac:roleName=rca-operator-manager-role webhook paths="./..." output:crd:artifacts:config=config/crd/bases output:rbac:artifacts:config=config/rbac

fmt:
	gofmt -w $$(find . -name '*.go' -not -path './vendor/*')

lint:
	golangci-lint run ./...

vet:
	go vet ./...

test: manifests generate
	KUBEBUILDER_ASSETS="$$($(ENVTEST) use -p path $(ENVTEST_K8S_VERSION))" go test ./...

docker-build:
	docker build -t $(IMG) .

deploy: manifests
	kubectl apply -k config/default
