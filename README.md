# Riverscapes Report Generators Repository ![logo](https://cdn.riverscapes.net/icons/products/reports/reports_64.png)

This repository holds the Python code to generate reports based on Riverscapes Consortium data, largely maintained in AWS Athena.

These reports are executed via our web front end at [reports.riverscapes.net](https://reports.riverscapes.net). For more information see the [Reports docs page](https://docs.riverscapes.net/products/reports). 

Each report type generator is a separate python project. The repository also includes scripts necessary to run the project with Fargate.

Code to maintain the web UI that allows users to trigger report generation with custom parameters is in another repository (private), [`rs-reports-monorepo`](https://github.com/Riverscapes/rs-reports-monorepo).

## Architecture Notes

- Metadata and units architecture (legacy + target patterns, with code examples): [docs/metadata-architecture.md](docs/metadata-architecture.md)
- Style-guide workflow (how to iterate on templates/CSS without touching data): [src/util/html/demo/README.md](src/util/html/demo/README.md)

## Setting up & running your own instance

Use `uv sync`. If you're going to make any changes, there are additional libraries used for development. Run `uv sync --extra dev` instead.

PDFs are rendered from the static HTML with **headless Chrome** (print-to-PDF)
so they match the on-screen layout exactly (CSS Grid, Flexbox, webfonts); the
browser binary is auto-detected (`CHROME_PATH` env var to pin one). Chrome is
the **only** supported PDF engine — no browser binary means PDF export fails.

## Running the "📋 Report Launcher" Task

If you run the "📋 Report Launcher" task from the launch.json file you will be prompted for which report to run and a series of choices to choose the parameters for that report. You can bypass these choices by setting optional environment variables in your `.env` file.

### For local IGO development

... you need spatialite. **On Windows** that means `mod_spatialite.dll` and dll hell
can be an issue. I had previously used the one with OSGeo4w. With some update, this stopped working. 
Now I get the dll from [gaia-gis](https://www.gaia-gis.it/gaia-sins/windows-bin-amd64/mod_spatialite-5.1.0-win-amd64.7z). Unzip that to a standalone folder and then add a `_spatialite.pth` to .venv\Lib\site-packages with the following (adjust path for your preferred location): 

```python
import os; p = r"C:\PortableApps\mod_spatialite-5.1.0-win-amd64"; os.path.isdir(p) and (os.add_dll_directory(p), os.environ.__setitem__("PATH", p + os.pathsep + os.environ.get("PATH", "")))
```

We should consider replace spatialite with native SQL functions. It wouldn't be that hard.

### Example .env file

```conf
# MANDATORY. You need to set these if you want the reports to run
DATA_ROOT=/where/i/store/my/data/rs_reports
SPATIALITE_PATH=/opt/homebrew/lib/mod_spatialite.8.dylib

# OPTIONAL OVERRIDES FOR "Rivers Need Space" REPORT
# RNS_AOI_GEOJSON=/my/awesome/aoi.geojson
# RNS_REPORT_NAME='Awesome Report'
# RNS_CSV=

# OPTIONAL OVERRIDES FOR "IGO Project" REPORT
IGO_AOI_GEOJSON=/my/awesome/aoi.geojson 
IGO_REPORT_NAME='Gary'
```

## Jupyter Notebook Output Stripping (nbstripout)

To keep notebook outputs (plots, binary, HTML, etc.) out of git commits, we use [nbstripout](https://github.com/kynan/nbstripout?tab=readme-ov-file) via pre-commit hooks. 

### Setup (one-time per clone)

1. Install all dev dependencies:
2. Install the pre-commit hook:

```sh
uv sync --extra dev
uv run pre-commit install
```

This ensures that any .ipynb files you commit will have their output cells automatically stripped.

### Usage

- Just commit as usual. The hook will run automatically.
- If it changed your file you'll see this as an additional change to add to your commit
- If you want to commit the output, it is possible to set the `keep_output` **tag** on a cell or the notebook. See [nbstripout readme](https://github.com/kynan/nbstripout?tab=readme-ov-file#keeping-output-on-specific-cells).
- if you want the output for yourself, you might keep a copy in a folder named `localonly` which has been added to .gitignore
- To manually check use or run all hooks on all files:
  
```sh
uv run pre-commit run --all-files
```

## Creating a new report

See NEW_REPORT.md in the monorepo, and other resources in the docs folder of this repo.