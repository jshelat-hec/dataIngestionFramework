# Deploys version3 code and the Dev test notebooks to the Dev Databricks workspace.
#
# Workspace layout (WorkspaceRoot):
#   sap_databricks_sync_sdk/src/dataIngestionFramework.py      (workspace file)
#   sap_databricks_sync_sdk/src/sap2databricks_raw_layer_main  (notebook)
#   tests/smoke_v3                                              (notebook)
#   tests/run_v3_sync                                           (notebook)
#
# The test notebooks add WorkspaceRoot to sys.path, so the import
# "from sap_databricks_sync_sdk.src.dataIngestionFramework import *" resolves to this copy.
#
# Usage: pwsh tests/dev/deploy_v3.ps1 [-Profile DEV] [-WorkspaceRoot /Workspace/Users/<user>/dif_version3]

param(
    [string]$Profile = "DEV",
    [string]$WorkspaceRoot = "/Workspace/Users/jshelat@hilcorp.com/dif_version3"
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

# Library module: imported as a workspace file
Invoke-Dbx @("workspace", "import", "$WorkspaceRoot/sap_databricks_sync_sdk/src/dataIngestionFramework.py",
    "--file", "$repoRoot\version3\dataIngestionFramework.py", "--format", "AUTO", "--overwrite")

# Notebooks
$notebooks = @(
    @{ Local = "$repoRoot\version3\sap2databricks_raw_layer_main.py"; Remote = "$WorkspaceRoot/sap_databricks_sync_sdk/src/sap2databricks_raw_layer_main" },
    @{ Local = "$repoRoot\tests\dev\smoke_v3.py";                    Remote = "$WorkspaceRoot/tests/smoke_v3" },
    @{ Local = "$repoRoot\tests\dev\run_v3_sync.py";                 Remote = "$WorkspaceRoot/tests/run_v3_sync" },
    @{ Local = "$repoRoot\tests\dev\test_batch1_failures.py";        Remote = "$WorkspaceRoot/tests/test_batch1_failures" },
    @{ Local = "$repoRoot\tests\dev\test_batch2_scratch.py";         Remote = "$WorkspaceRoot/tests/test_batch2_scratch" },
    @{ Local = "$repoRoot\tests\dev\test_batch2_sync_runs.py";       Remote = "$WorkspaceRoot/tests/test_batch2_sync_runs" },
    @{ Local = "$repoRoot\tests\dev\test_item2_3_truncate_failure.py"; Remote = "$WorkspaceRoot/tests/test_item2_3_truncate_failure" },
    @{ Local = "$repoRoot\tests\dev\test_batch3.py";                 Remote = "$WorkspaceRoot/tests/test_batch3" },
    @{ Local = "$repoRoot\tests\dev\test_batch5.py";                 Remote = "$WorkspaceRoot/tests/test_batch5" },
    @{ Local = "$repoRoot\tests\dev\test_batch5_9_to_5_13.py";       Remote = "$WorkspaceRoot/tests/test_batch5_9_to_5_13" },
    @{ Local = "$repoRoot\tests\dev\test_i6_bkpf_post_sync.py";      Remote = "$WorkspaceRoot/tests/test_i6_bkpf_post_sync" },
    @{ Local = "$repoRoot\tests\dev\run_v3_no_widgets.py";           Remote = "$WorkspaceRoot/tests/run_v3_no_widgets" },
    @{ Local = "$repoRoot\tests\dev\test_metadata_query_acdoca.py";  Remote = "$WorkspaceRoot/tests/test_metadata_query_acdoca" },
    @{ Local = "$repoRoot\tests\dev\test_metadata_query_pk.py";      Remote = "$WorkspaceRoot/tests/test_metadata_query_pk" },
    @{ Local = "$repoRoot\tests\dev\test_item2_4_read_order.py";     Remote = "$WorkspaceRoot/tests/test_item2_4_read_order" },
    @{ Local = "$repoRoot\tests\dev\test_item5_19_setup_failures.py"; Remote = "$WorkspaceRoot/tests/test_item5_19_setup_failures" },
    @{ Local = "$repoRoot\tests\dev\test_item3_5_cluster_validation.py"; Remote = "$WorkspaceRoot/tests/test_item3_5_cluster_validation" },
    @{ Local = "$repoRoot\tests\dev\test_acdoca_sync.py";            Remote = "$WorkspaceRoot/tests/test_acdoca_sync" }
)
foreach ($nb in $notebooks) {
    Invoke-Dbx @("workspace", "import", $nb.Remote, "--file", $nb.Local, "--format", "SOURCE", "--language", "PYTHON", "--overwrite")
}

$commit = (git -C $repoRoot rev-parse --short HEAD)
$dirty = if (git -C $repoRoot status --porcelain -- version3 tests) { " (with uncommitted changes)" } else { "" }
Write-Host "Deployed version3 from commit $commit$dirty to $WorkspaceRoot"
