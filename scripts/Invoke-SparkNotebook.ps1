param(
    [string]$Notebook = 'notebooks/05_sentiment_script_aware.ipynb',
    [switch]$AuditOnly,
    [switch]$PersistOutputs
)

# Execute notebook cells on the Docker Spark cluster without exporting .py.
# -PersistOutputs updates the selected notebook in place after a successful run.
$ErrorActionPreference = 'Stop'
$projectRoot = Split-Path -Parent $PSScriptRoot
$notebookPath = (Resolve-Path -LiteralPath (Join-Path $projectRoot $Notebook)).Path
$notebookRoot = [IO.Path]::GetFullPath((Join-Path $projectRoot 'notebooks'))
if (-not $notebookPath.StartsWith($notebookRoot + [IO.Path]::DirectorySeparatorChar,
        [StringComparison]::OrdinalIgnoreCase)) {
    throw 'Choose a notebook inside the project notebooks directory.'
}
$relativeNotebook = $notebookPath.Substring($notebookRoot.Length + 1).Replace('\', '/')
$containerNotebook = '/opt/lahjalens/notebooks/' + $relativeNotebook
$dockerCommand = Get-Command docker -ErrorAction SilentlyContinue
if ($dockerCommand) {
    $dockerExe = $dockerCommand.Source
} else {
    $dockerExe = Join-Path $env:LOCALAPPDATA 'Programs\DockerDesktop\resources\bin\docker.exe'
    if (-not (Test-Path -LiteralPath $dockerExe)) {
        throw 'Docker CLI not found. Add Docker Desktop resources/bin to PATH.'
    }
}
$mode = if ($AuditOnly) { 'audit' } else { 'full' }
$bootstrap = @'
import json
import contextlib
import io
import os
import sys
from pathlib import Path

os.environ['PYSPARK_SUBMIT_ARGS'] = (
    '--master spark://spark-master:7077 --driver-memory 1g --executor-memory 1g '
    '--conf spark.cores.max=4 --conf spark.executor.cores=2 '
    '--conf spark.executorEnv.PYTHONPATH=/tmp/lahjalens-python '
    '--conf spark.hadoop.dfs.replication=2 pyspark-shell'
)
notebook_path = Path(sys.argv[1])
notebook = json.loads(notebook_path.read_text(encoding="utf-8"))
scope = {"__name__": "__main__"}
persist_outputs = sys.argv[3] == "persist"
execution_count = 0
cell_display_outputs = []
persist_path = notebook_path.with_name(
    "." + notebook_path.name + "." + str(os.getpid()) + ".tmp"
)

def save_notebook():
    persist_path.write_text(
        json.dumps(notebook, ensure_ascii=False, indent=1) + "\n",
        encoding="utf-8",
    )

def capture_display(value):
    bundle = {}
    if hasattr(value, "_repr_svg_"):
        rendered = value._repr_svg_()
        if rendered:
            bundle["image/svg+xml"] = rendered
    if hasattr(value, "_repr_html_"):
        rendered = value._repr_html_()
        if rendered:
            bundle["text/html"] = rendered
    if bundle:
        cell_display_outputs.append({
            "output_type": "display_data",
            "data": bundle,
            "metadata": {},
        })

scope["display"] = capture_display

def set_cell_output(cell, output_text):
    cell["outputs"] = []
    if output_text:
        cell["outputs"].append({
            "output_type": "stream",
            "name": "stdout",
            "text": output_text.splitlines(keepends=True),
        })
    cell["outputs"].extend(cell_display_outputs)

execution_succeeded = False
try:
    for i, cell in enumerate(notebook["cells"]):
        if cell["cell_type"] != "code":
            continue
        if sys.argv[2] == "audit" and cell.get("id") not in ("config", "audit", "features"):
            continue
        print("NOTEBOOK_CELL", i, cell.get("id", ""), flush=True)
        source = "".join(cell["source"])
        if persist_outputs:
            execution_count += 1
            cell["execution_count"] = execution_count
            capture = io.StringIO()
            cell_display_outputs.clear()
            try:
                with contextlib.redirect_stdout(capture):
                    exec(compile(source, str(notebook_path) + ":cell_" + str(i), "exec"), scope)
            except Exception:
                set_cell_output(cell, capture.getvalue())
                save_notebook()
                raise
            output_text = capture.getvalue()
            set_cell_output(cell, output_text)
            save_notebook()
            if output_text:
                print(output_text, end="", flush=True)
        else:
            exec(compile(source, str(notebook_path) + ":cell_" + str(i), "exec"), scope)
    execution_succeeded = True
finally:
    try:
        if "spark" in scope:
            scope["spark"].stop()
    finally:
        if persist_outputs:
            save_notebook()
            if execution_succeeded:
                os.replace(persist_path, notebook_path)
            else:
                persist_path.unlink(missing_ok=True)
'@

$previousEncoding = $OutputEncoding
$edaOptions = @()
foreach ($name in @(
    'LAHJALENS_EDA_MODE',
    'LAHJALENS_EDA_SILVER_PATH',
    'LAHJALENS_EDA_REPLAY_START',
    'LAHJALENS_EDA_REPLAY_END'
)) {
    $value = [Environment]::GetEnvironmentVariable($name)
    if ($value) {
        $edaOptions += @('--env', "$name=$value")
    }
}
Push-Location $projectRoot
try {
    $OutputEncoding = New-Object System.Text.UTF8Encoding $false
    $persistMode = if ($PersistOutputs) { 'persist' } else { 'no-persist' }
    # PySpark starts its gateway through spark-submit. Notebook code is read
    # on stdin; no temporary Python script or notebook server is needed.
    $bootstrap | & $dockerExe compose exec -T `
        --env PYTHONPATH=/tmp/lahjalens-python:/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.7-src.zip `
        --env SPARK_HOME=/opt/spark `
        @edaOptions spark-master python3 - $containerNotebook $mode $persistMode
    if ($LASTEXITCODE -ne 0) {
        throw "Notebook failed (exit $LASTEXITCODE). Check Docker services and NumPy availability."
    }
} finally {
    $OutputEncoding = $previousEncoding
    Pop-Location
}
