<#
.SYNOPSIS
  Local developer tasks for the Azure/Databricks lakehouse.

.EXAMPLES
  ./scripts/dev.ps1 setup
  ./scripts/dev.ps1 image
  ./scripts/dev.ps1 test
  ./scripts/dev.ps1 docker-test
  ./scripts/dev.ps1 local-run
#>
param(
  [ValidateSet("setup", "lint", "fmt", "test", "image", "docker-test", "local-run", "shell")]
  [string]$Task = "test"
)

$ErrorActionPreference = "Stop"
$repo = (Resolve-Path (Join-Path $PSScriptRoot "..")).Path
$python = Join-Path $repo ".venv\Scripts\python.exe"
$image = "ecommerce-delta-dev:3.5"

switch ($Task) {
  "setup" {
    if (-not (Test-Path $python)) { python -m venv (Join-Path $repo ".venv") }
    & $python -m pip install --upgrade pip
    & $python -m pip install -r (Join-Path $repo "requirements-dev.txt")
  }
  "lint" { & $python -m ruff check . }
  "fmt" { & $python -m ruff format . }
  "test" { & $python -m pytest -q }
  "image" { & docker build -f (Join-Path $repo "docker/dev.Dockerfile") -t $image $repo }
  "docker-test" {
    & docker run --rm -v "${repo}:/workspace" -w /workspace $image python -m pytest -q
  }
  "local-run" {
    & docker run --rm -v "${repo}:/workspace" -w /workspace $image python scripts/local_run.py
  }
  "shell" { & docker run --rm -it -v "${repo}:/workspace" -w /workspace $image bash }
}
