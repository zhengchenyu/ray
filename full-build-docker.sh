#!/bin/bash
set -euo pipefail

# Configuration
PYTHON_VERSION="3.11"
RAY_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
OUTPUT_WHEEL_DIR="${RAY_ROOT}/.whl"
BUILDER_IMAGE="ray-builder:${PYTHON_VERSION}"
COMMIT_SHA=$(git rev-parse --short HEAD)
FINAL_IMAGE="rayproject/ray:dev-${COMMIT_SHA}"

# 0. Build Base Deps Image (if not exists or forced)
# This mirrors the logic in build-docker.sh to create the base environment
echo "--- Building/Checking Base Deps Image ---"
if [[ "$(docker images -q rayproject/base-deps:dev 2> /dev/null)" == "" ]]; then
    echo "Image rayproject/base-deps:dev not found. Building it..."
    
    RAY_DEPS_BUILD_DIR="$(mktemp -d)"
    cp docker/base-deps/Dockerfile "${RAY_DEPS_BUILD_DIR}/."
    mkdir -p "${RAY_DEPS_BUILD_DIR}/python"
    
    # Copy requirements
    cp python/requirements_compiled.txt "${RAY_DEPS_BUILD_DIR}/python/requirements_compiled.txt"
    
    # Determine python depset file. Assuming 3.10 based on config.
    # Note: Logic adapted from build-docker.sh
    PYTHON_DEPSET_FILE_NAME="ray_base_deps_py${PYTHON_VERSION}.lock"
    REQUIREMENTS_FILE_BASE_DEPS="python/deplocks/base_deps/${PYTHON_DEPSET_FILE_NAME}"
    
    if [ ! -f "${REQUIREMENTS_FILE_BASE_DEPS}" ]; then
        echo "Error: Lock file ${REQUIREMENTS_FILE_BASE_DEPS} not found."
        echo "Please ensure you are in the ray root directory and python version is correct."
        exit 1
    fi
    
    cp "${REQUIREMENTS_FILE_BASE_DEPS}" "${RAY_DEPS_BUILD_DIR}/."

    docker build \
        --build-arg BASE_IMAGE="ubuntu:22.04" \
        --build-arg PYTHON_VERSION="${PYTHON_VERSION}" \
        --build-arg PYTHON_DEPSET="${PYTHON_DEPSET_FILE_NAME}" \
        -t "rayproject/base-deps:dev" \
        "${RAY_DEPS_BUILD_DIR}"
        
    rm -rf "${RAY_DEPS_BUILD_DIR}"
else
    echo "Image rayproject/base-deps:dev exists. Skipping build."
fi

# 1. Prepare Docker Environment (Builder Image)
# We use the Ray base-deps image as a starting point, but we need to ensure
# it has Bazel and Node.js for building from source.
echo "--- Preparing Builder Image ---"
# We supply the Dockerfile via stdin (-f -) but provide the current directory (.) as the build context.
docker build -t "${BUILDER_IMAGE}" -f - . <<EOF
FROM rayproject/base-deps:dev
# Install necessary build tools that might be missing in base-deps
# Also symlink python3 to /usr/local/bin so Bazel actions with restricted PATH can find it
RUN sudo apt-get update && sudo apt-get install -y curl build-essential unzip git openjdk-11-jdk maven && \
    sudo ln -s /home/ray/anaconda3/bin/python /usr/local/bin/python3 && \
    sudo ln -s /home/ray/anaconda3/bin/python /usr/local/bin/python

# Install Bazelisk (managed Bazel)
RUN sudo curl -L https://github.com/bazelbuild/bazelisk/releases/latest/download/bazelisk-linux-amd64 -o /usr/local/bin/bazel && \
    sudo chmod +x /usr/local/bin/bazel

# Install Node.js (for Dashboard)
RUN curl -fsSL https://deb.nodesource.com/setup_16.x | sudo -E bash - && \
    sudo apt-get install -y nodejs

# Pre-install python dependencies to speed up repeated builds
COPY python/requirements.txt /tmp/requirements.txt
RUN pip install -r /tmp/requirements.txt
EOF

# 2. Compile Ray (Wheel) inside Docker
echo "--- Compiling Ray inside Docker ---"
mkdir -p "${OUTPUT_WHEEL_DIR}"

# Clean up old wheel files to avoid accumulation
if [ -n "$(ls -A "${OUTPUT_WHEEL_DIR}"/*.whl 2>/dev/null)" ]; then
    echo "Cleaning up old wheel files in ${OUTPUT_WHEEL_DIR}..."
    rm -f "${OUTPUT_WHEEL_DIR}"/*.whl
fi

# We mount the source code to /ray
# We use the builder image to run the build commands
docker run --rm \
    -v "${RAY_ROOT}:/ray" \
    -w /ray \
    -e FULL_VERBOSITY=1 \
    -e RAY_COMMIT_SHA="${COMMIT_SHA}" \
    -e RAY_INSTALL_JAVA=1 \
    "${BUILDER_IMAGE}" \
    /bin/bash -c "
        set -ex
        
        # 1. Build Dashboard
        cd python/ray/dashboard/client
        npm ci
        npm run build
        cd ../../../..

        # 2. Build Ray Wheel
        cd python
        
        # Clean up dist directory to ensure only one wheel is generated
        rm -rf dist

        # Inject Commit Hash into _version.py
        # 1. Replace placeholder {{RAY_COMMIT_SHA}}
        sed -i \"s/{{RAY_COMMIT_SHA}}/\${RAY_COMMIT_SHA}/g\" ray/_version.py
        # 2. Append +<sha> to version string for wheel filename
        # This changes line like: version = \"2.53.0\" -> version = \"2.53.0+\${RAY_COMMIT_SHA}\"
        sed -i \"s/^version = \\\"\(.*\)\\\"/version = \\\"\\1+\${RAY_COMMIT_SHA}\\\"/g\" ray/_version.py
        
        # Ensure we are using the right python
        # Ensure we are using the right python
        pip install -r requirements.txt
        
        # Build the wheel
        # This triggers Bazel build for C++ components
        python setup.py bdist_wheel
        
        # Copy wheel to mapped output directory
        cp dist/*.whl /ray/.whl/
        
        # Clean up to avoid permission issues if mapped users differ, 
        # though we run as root/user in docker usually.
        # Ideally check permission.
    "

# 3. Build Final Docker Image
echo "--- Building Final Ray Docker Image ---"
# Find the generated wheel (should be only one after cleaning dist directory)
WHEEL_FILE=$(ls "${OUTPUT_WHEEL_DIR}"/ray-*.whl 2>/dev/null | head -n 1)
WHEEL_NAME=$(basename "${WHEEL_FILE}")

if [ -z "${WHEEL_FILE}" ]; then
    echo "Error: No wheel file found in ${OUTPUT_WHEEL_DIR}"
    exit 1
fi

echo "Using wheel: ${WHEEL_NAME}"

# We use the existing build-docker.sh logic but bypass the URL download
# by constructing the build context manually or passing args.
# build-docker.sh expects WHEEL_PATH relative to context.

# Let's use docker build directly to be sure, using the logic from build-docker.sh
# Context is a temporary dir usually, but here we can use RAY_ROOT or a temp dir.

BUILD_CONTEXT="$(mktemp -d)"
echo "Created build context at ${BUILD_CONTEXT}"

# Prepare context
cp docker/ray/Dockerfile "${BUILD_CONTEXT}/"
mkdir -p "${BUILD_CONTEXT}/.whl"
cp "${WHEEL_FILE}" "${BUILD_CONTEXT}/.whl/"

# Build
docker build \
    --build-arg FULL_BASE_IMAGE="rayproject/base-deps:dev" \
    --build-arg WHEEL_PATH=".whl/${WHEEL_NAME}" \
    -t "${FINAL_IMAGE}" \
    "${BUILD_CONTEXT}"

echo "--- Success! ---"
echo "Ray Docker image built: ${FINAL_IMAGE}"
echo "Run it with: docker run -it ${FINAL_IMAGE} ray --version"
