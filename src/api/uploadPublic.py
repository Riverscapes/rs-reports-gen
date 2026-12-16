"""Upload report outputs to the Riverscapes API."""

from __future__ import annotations

import argparse
import json
import logging
import sys
import traceback
from pathlib import Path

import questionary
from rsxml import Logger, dotenv
from termcolor import colored

from api.lib.file_utils import collect_output_files
from api.lib.RSReportsAPI import RSReportsAPI, resolve_stage
from api.lib.upload import upload_files

GLOBAL_USER_ID = 'GLOBAL'
DEFAULT_UPLOAD_TIMEOUT = 900


def upload_outputs(
    api_client: RSReportsAPI,
    outputs_dir: str | Path | None = None,
    index_json: str | Path | None = None,
    report_id: str | None = None,
) -> str:
    """Upload a public project report to the API.

    Args:
        api_client (RSReportsAPI): Instance of RSReportsAPI.
        outputs_dir (str, optional): Path to the directory containing output files. Defaults to None.
        index_json (str, optional): Path to the index JSON file. Defaults to None.
        report_id (str, optional): ID of the report to upload files to. Defaults to None.

    Returns:
        str: The report ID the outputs were uploaded to (created via the API
            when ``report_id`` is not supplied).
    """

    log = Logger("Upload Outputs")
    log.title("API Upload Outputs")

    if not report_id:
        log.info("No report ID supplied")
        if index_json:
            # An index JSON was supplied, which can only mean "create a new
            # report" — skip the interactive question entirely (automation).
            create_new = True
        else:
            create_new = questionary.confirm(message='Create a new report?', default=True).ask()
        if not create_new:
            report_id = questionary.text(message="Enter the report ID").ask()
            if not report_id:
                log.error('You need to supply a report ID or create a new report')
                raise RuntimeError("No report ID supplied")

    # If the user didn't provide these via args or env, prompt for them
    if not outputs_dir:
        q_outputs_dir = questionary.path(message="Path to the directory containing output files").ask()
        q_outputs_dir = Path(q_outputs_dir.strip('"'))
        if not q_outputs_dir.is_dir():
            log.error('You need to supply a valid path to the directory containing output files')
            raise RuntimeError("No valid outputs directory supplied")
        outputs_dir = q_outputs_dir

    # If there's no report ID then we are creating a new one
    if not report_id:
        # If there's no index JSON then we need to prompt for it
        if not index_json:
            log.info('You need to supply a path to a JSON file with the report parameters')
            log.info('The format of this json file should be: ')
            log.info(
                colored(
                    json.dumps(
                        {"name": "Report name", "description": "Report description", "reportTypeId": "Report type ID (e.g., rs-hydrofabric)"},
                    ),
                    'cyan',
                )
            )

            q_index_json = questionary.path(message="Path to index JSON file").ask()
            q_index_json = q_index_json.strip('"')
            index_json = q_index_json

        if index_json is None:
            log.info('You need to supply a valid path to a JSON file with the index parameters')
            raise RuntimeError("No valid index JSON file supplied")
        else:
            index_json_path = Path(index_json)
            if not index_json_path.is_file() or index_json_path.suffix != '.json':
                log.info('You need to supply a valid path to a JSON file with the index parameters')
                raise RuntimeError("No valid index JSON file supplied")

        index_data = json.loads(index_json_path.read_text(encoding='utf-8'))
        if not isinstance(index_data, dict):
            raise RuntimeError("Index JSON file does not contain a valid JSON object")
        name = index_data.get("name")
        description = index_data.get("description")
        report_type_id = index_data.get("reportTypeId")
        if not name or not description or not report_type_id:
            raise RuntimeError("Index JSON file is missing required fields: name, description, reportTypeId")

        create_mutation = api_client.load_mutation("CreateReport")
        create_variables = {"userId": GLOBAL_USER_ID, "report": {"name": name, "description": description, "reportTypeId": report_type_id}}
        create_res = api_client.run_query(create_mutation, create_variables)
        if not create_res or "errors" in create_res:
            raise RuntimeError(f"API CreateReport mutation failed: {create_res}")
        report_id = create_res.get("data", {}).get("createReport", {}).get("id")
        if not report_id:
            raise RuntimeError(f"API CreateReport mutation did not return a report ID: {create_res}")
        log.info(f"Created new report with ID: {report_id}")

    files_to_upload = collect_output_files(outputs_dir)
    if not files_to_upload:
        log.warning("No output files found to upload.")

    with api_client:
        upload_files(api_client, GLOBAL_USER_ID, report_id, files_to_upload, timeout=DEFAULT_UPLOAD_TIMEOUT)

    # Now call StartUpload mutation
    # NOTE: We can get fancier with messaging but for now the Cybercastor task completion should
    # signal the completion of the report
    # log.info("Notifying API of completed uploads")
    update_mutation = api_client.load_mutation("UpdateReport")
    update_variables = {
        "userId": GLOBAL_USER_ID,
        "reportId": report_id,
        "report": {
            "progress": 100,
            "statusMessage": "Upload complete",
            "status": "COMPLETE",
        },
    }
    start_res = api_client.run_query(update_mutation, update_variables)
    if not start_res or "errors" in start_res:
        raise RuntimeError(f"API StartUpload mutation failed: {start_res}")
    log.info("API StartUpload mutation successful")
    return report_id


def main() -> None:
    """CLI entry point for uploading report outputs."""

    parser = argparse.ArgumentParser()
    parser.add_argument("--outputs_dir", help="Directory containing output files to upload.", type=str, default=None)
    parser.add_argument("--index_json", help="Path to the index JSON file.", type=str, default=None)
    parser.add_argument("--stage", help="API stage (falls back to REPORTS_STAGE, then STAGE, in the environment).", type=str)
    parser.add_argument("--report-id", help="Report ID (If none specified then it will walk you through creating a new report).", type=str, default=None)

    args = dotenv.parse_args_env(parser)

    stage = resolve_stage(args.stage)

    if not stage:
        print("No stage supplied or found in environment as REPORTS_STAGE or STAGE")
        sys.exit(1)

    log = Logger("Upload Public Setup")
    log.setup(log_level=logging.DEBUG)

    try:
        with RSReportsAPI(stage=stage) as api_client:
            upload_outputs(
                api_client=api_client,
                outputs_dir=args.outputs_dir,
                index_json=args.index_json,
                report_id=args.report_id,
            )
        sys.exit(0)
    except Exception as exc:  # pragma: no cover - CLI safety net
        log.error(exc)
        traceback.print_exc(file=sys.stdout)
        sys.exit(1)


if __name__ == "__main__":
    main()
