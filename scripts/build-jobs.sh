#!/usr/bin/env bash
# Builds jobs/target/lab-jobs.jar inside a Maven container (no local JDK or Maven needed).
set -euo pipefail
root="$(cd "$(dirname "$0")/.." && pwd)"
docker run --rm \
  -v "$root/jobs:/src" \
  -v hadoop-lab-m2:/root/.m2 \
  -w /src \
  maven:3.9.9-eclipse-temurin-11 \
  mvn -B -q package
echo "Built jobs/target/lab-jobs.jar (visible in the containers as /lab/jobs/target/lab-jobs.jar)"
