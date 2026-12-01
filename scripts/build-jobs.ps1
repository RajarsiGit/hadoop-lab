# Builds jobs/target/lab-jobs.jar inside a Maven container (no local JDK or Maven needed).
# The Maven cache lives in the Docker volume "hadoop-lab-m2", so rebuilds are fast.
$ErrorActionPreference = 'Stop'
$root = Split-Path -Parent $PSScriptRoot
docker run --rm `
  -v "${root}/jobs:/src" `
  -v hadoop-lab-m2:/root/.m2 `
  -w /src `
  maven:3.9.9-eclipse-temurin-11 `
  mvn -B -q package
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
Write-Host "Built jobs/target/lab-jobs.jar (visible in the containers as /lab/jobs/target/lab-jobs.jar)"
