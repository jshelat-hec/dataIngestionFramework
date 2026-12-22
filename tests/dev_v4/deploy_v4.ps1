# Deploys version4 code and the version 4 Dev test notebooks to the Dev Databricks workspace.
#
# Workspace layout (WorkspaceRoot), the same as for version 3 (tests/dev/deploy_v3.ps1):
#   sap_databricks_sync_sdk/src/dataIngestionFramework.py      (workspace file)
#   sap_databricks_sync_sdk/src/sap2databricks_raw_layer_main  (notebook)
#   tests/<notebook>                                            (test notebooks from tests/dev_v4)
#
# The test notebooks add WorkspaceRoot to sys.path, so "sap_databricks_sync_sdk.src.dataIngestionFramework"
# resolves to this copy.
#
# Usage: pwsh tests/dev_v4/deploy_v4.ps1 [-Profile DEV] [-WorkspaceRoot /Workspace/Users/<user>/dif_version4]

param(
    [string]$Profile = "DEV",
    [string]$WorkspaceRoot = "/Workspace/Users/jshelat@hilcorp.com/dif_version4"
)

$ErrorActionPreference = "Stop"
$repoRoot = Resolve-Path (Join-Path $PSScriptRoot "..\..")

function Invoke-Dbx {
    param([string[]]$CliArgs)
    & databricks @CliArgs --profile $Profile
    if ($LASTEXITCODE -ne 0) { throw "databricks $($CliArgs -join ' ') failed with exit code $LASTEXITCODE" }
}

Invoke-Dbx @("workspace", "mkdirs", "$WorkspaceRoot/sap_databricks_sync_sdk/src")
Invoke-Dbx @("workspace", "mkdirs", "$WorkspaceRoot/tests")

Invoke-Dbx @("workspace", "import", "$WorkspaceRoot/sap_databricks_sync_sdk/src/dataIngestionFramework.py",
    "--file", "$repoRoot\version4\dataIngestionFramework.py", "--format", "AUTO", "--overwrite")

$notebooks = @(
    @{ Local = "$repoRoot\version4\sap2databricks_raw_layer_main.py"; Remote = "$WorkspaceRoot/sap_databricks_sync_sdk/src/sap2databricks_raw_layer_main" },
    @{ Local = "$repoRoot\tests\dev_v4\test_v4_run_log.py";        Remote = "$WorkspaceRoot/tests/test_v4_run_log" },
    @{ Local = "$repoRoot\tests\dev_v4\run_v4_sync.py";            Remote = "$WorkspaceRoot/tests/run_v4_sync" },
    @{ Local = "$repoRoot\tests\dev_v4\test_v4_dedup_scope.py";    Remote = "$WorkspaceRoot/tests/test_v4_dedup_scope" },
    @{ Local = "$repoRoot\tests\dev_v4\run_v4_full_dedup.py";      Remote = "$WorkspaceRoot/tests/run_v4_full_dedup" }
)
foreach ($nb in $notebooks) {
    Invoke-Dbx @("workspace", "import", $nb.Remote, "--file", $nb.Local, "--format", "SOURCE", "--language", "PYTHON", "--overwrite")
}

$commit = (git -C $repoRoot rev-parse --short HEAD)
$dirty = if (git -C $repoRoot status --porcelain -- version4 tests/dev_v4) { " (with uncommitted changes)" } else { "" }
Write-Host "Deployed version4 from commit $commit$dirty to $WorkspaceRoot"
