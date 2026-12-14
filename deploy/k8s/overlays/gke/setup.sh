#!/usr/bin/env bash
set -euo pipefail

# Provision GKE cluster, Artifact Registry, build/push linux/amd64 images, and deploy raftkv.
# Usage:
#   ./deploy/k8s/overlays/gke/setup.sh [PROJECT_ID] [ZONE] [CLUSTER_NAME]

PROJECT_ID="${1:-$(gcloud config get-value project --quiet 2>/dev/null || true)}"
if [[ -z "${PROJECT_ID}" ]]; then
  echo "Usage: $0 <PROJECT_ID> [ZONE] [CLUSTER_NAME]" >&2
  exit 1
fi

ZONE="${2:-us-central1-a}"
REGION="${ZONE%-*}"
CLUSTER_NAME="${3:-raftkv-bench}"
AR_REPO="${AR_REPO:-raftkv}"
IMAGE_TAG="${IMAGE_TAG:-latest}"
REGISTRY="${REGION}-docker.pkg.dev/${PROJECT_ID}/${AR_REPO}"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../../../.." && pwd)"

echo "==> Project: ${PROJECT_ID} | Zone: ${ZONE} | Cluster: ${CLUSTER_NAME} | Registry: ${REGISTRY}"

echo "==> Enabling GKE and Artifact Registry APIs..."
gcloud services enable container.googleapis.com artifactregistry.googleapis.com \
  --project="${PROJECT_ID}" --quiet

if ! gcloud artifacts repositories describe "${AR_REPO}" \
  --location="${REGION}" --project="${PROJECT_ID}" --quiet >/dev/null 2>&1; then
  echo "==> Creating Artifact Registry repository '${AR_REPO}' in ${REGION}..."
  gcloud artifacts repositories create "${AR_REPO}" \
    --repository-format=docker \
    --location="${REGION}" \
    --project="${PROJECT_ID}" \
    --description="raftkv benchmark images" \
    --quiet
fi

gcloud auth configure-docker "${REGION}-docker.pkg.dev" --quiet

PROJECT_NUMBER="$(gcloud projects describe "${PROJECT_ID}" --format="value(projectNumber)" --quiet)"
echo "==> Granting Artifact Registry reader to GKE default compute SA (${PROJECT_NUMBER}-compute@developer.gserviceaccount.com)..."
gcloud artifacts repositories add-iam-policy-binding "${AR_REPO}" \
  --location="${REGION}" \
  --project="${PROJECT_ID}" \
  --member="serviceAccount:${PROJECT_NUMBER}-compute@developer.gserviceaccount.com" \
  --role="roles/artifactregistry.reader" \
  --quiet >/dev/null

if ! gcloud container clusters describe "${CLUSTER_NAME}" \
  --zone="${ZONE}" --project="${PROJECT_ID}" --quiet >/dev/null 2>&1; then
  echo "==> Creating GKE cluster '${CLUSTER_NAME}' in ${ZONE}..."
  gcloud container clusters create "${CLUSTER_NAME}" \
    --project="${PROJECT_ID}" \
    --zone="${ZONE}" \
    --num-nodes=1 \
    --machine-type=e2-standard-2 \
    --quiet

  echo "==> Creating pool-cache (3 x e2-standard-2 = 6 vCPUs)..."
  gcloud container node-pools create pool-cache \
    --cluster="${CLUSTER_NAME}" --zone="${ZONE}" --project="${PROJECT_ID}" \
    --num-nodes=3 --machine-type=e2-standard-2 --disk-type=pd-standard --disk-size=50 \
    --quiet

  echo "==> Removing default-pool before creating remaining pools (keeps peak <= 12 vCPUs)..."
  gcloud container node-pools delete default-pool \
    --cluster="${CLUSTER_NAME}" --zone="${ZONE}" --project="${PROJECT_ID}" \
    --quiet

  echo "==> Creating pool-db (1 x e2-standard-2 = 2 vCPUs) and pool-loadgen (1 x e2-standard-4 = 4 vCPUs)..."
  gcloud container node-pools create pool-db \
    --cluster="${CLUSTER_NAME}" --zone="${ZONE}" --project="${PROJECT_ID}" \
    --num-nodes=1 --machine-type=e2-standard-2 --disk-type=pd-standard --disk-size=50 \
    --quiet

  gcloud container node-pools create pool-loadgen \
    --cluster="${CLUSTER_NAME}" --zone="${ZONE}" --project="${PROJECT_ID}" \
    --num-nodes=1 --machine-type=e2-standard-4 --disk-type=pd-standard --disk-size=50 \
    --quiet
fi

echo "==> Fetching cluster credentials..."
gcloud container clusters get-credentials "${CLUSTER_NAME}" \
  --zone="${ZONE}" --project="${PROJECT_ID}" --quiet

echo "==> Building and pushing linux/amd64 container images..."
for target in raftkv shardedkv loadgen; do
  docker buildx build \
    --platform linux/amd64 \
    --target "${target}" \
    --tag "${REGISTRY}/${target}:${IMAGE_TAG}" \
    --push \
    "${REPO_ROOT}"
done

echo "==> Updating GKE Kustomize image references..."
sed -i.bak "s|us-central1-docker.pkg.dev/YOUR_PROJECT_ID/raftkv|${REGISTRY}|g" "${SCRIPT_DIR}/kustomization.yaml"
rm -f "${SCRIPT_DIR}/kustomization.yaml.bak"

echo "==> Applying GKE manifests..."
kubectl apply -k "${SCRIPT_DIR}"

echo ""
echo "Done! To run a benchmark trial on GKE:"
echo "  python3 bench/run_trial.py --system a --policy wtinylfu --rate 500 \\"
echo "    --warmup-sec 1200 --baseline-sec 120 --observe-sec 300 \\"
echo "    --image=${REGISTRY}/loadgen:${IMAGE_TAG} --image-pull-policy=Always --node-pool=pool-loadgen"
