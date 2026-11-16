"""
Loader: Synthea FHIR bundles -> HAPI FHIR server.

Run from the project root with the venv active and HAPI running:

    python load_patients.py                                    # sample folder, local HAPI
    python load_patients.py test-data/patients/raw             # full dataset, local HAPI
    python load_patients.py /Users/<you>/synthea-data/output/fhir \
        --hapi-url http://localhost:18081/fhir \
        --output test-data/patient-ids-aws.csv                 # AWS HAPI via SSH tunnel

Skips deceased patients and any bundle without a Patient resource
(e.g. hospital/practitioner bundles), and writes a CSV mapping
Synthea ID -> HAPI ID, in sorted file order.

Safe to re-run: each patient is created with a FHIR conditional create
(If-None-Exist on its Synthea identifier), so a patient that is already in
HAPI is returned instead of duplicated. If the connection drops, just run the
same command again and it continues where it stopped.

Each HAPI server gets its own CSV (e.g. patient-ids-aws.csv). The experiment
runner takes it with --patients-csv; because rows are in the same sorted
order, the seeded workload picks the same Synthea patients on every server.
"""
import argparse
import csv
import json
import os
import time

import requests

DEFAULT_INPUT_DIR = "test-data/patients/raw-sample"
DEFAULT_HAPI_BASE_URL = "http://localhost:8081/fhir"
DEFAULT_OUTPUT_CSV = "test-data/patient-ids.csv"
SYNTHEA_IDENTIFIER_SYSTEM = "https://github.com/synthetichealth/synthea"

MAX_ATTEMPTS = 6
REQUEST_TIMEOUT_S = 30


def is_deceased(patient_resource):
    return (
        "deceasedDateTime" in patient_resource
        or patient_resource.get("deceasedBoolean") is True
    )


def extract_patient_resource(bundle):
    for entry in bundle.get("entry", []):
        resource = entry.get("resource", {})
        if resource.get("resourceType") == "Patient":
            return resource
    return None


def synthea_identifier(patient):
    """The Synthea UUID identifier, used to recognise a patient already in HAPI."""
    for identifier in patient.get("identifier", []):
        if identifier.get("system") == SYNTHEA_IDENTIFIER_SYSTEM and identifier.get("value"):
            return identifier["value"]
    return None


def hapi_id_from_response(response):
    """Patient ID from the response body, or from the Location header if the body is empty."""
    try:
        body = response.json()
        if body.get("resourceType") == "Patient" and body.get("id"):
            return body["id"]
    except ValueError:
        pass
    location = response.headers.get("Location") or response.headers.get("Content-Location") or ""
    parts = location.split("/")
    if "Patient" in parts and parts.index("Patient") + 1 < len(parts):
        return parts[parts.index("Patient") + 1]
    raise RuntimeError(f"Could not read the patient ID from HAPI's response ({response.status_code})")


def create_patient(session, hapi_base_url, patient, identifier_value):
    """Conditional create with retries. Returns the HAPI patient ID."""
    headers = {
        "Content-Type": "application/fhir+json",
        "Accept": "application/fhir+json",
        "Prefer": "return=representation",
    }
    if identifier_value:
        headers["If-None-Exist"] = f"identifier={SYNTHEA_IDENTIFIER_SYSTEM}|{identifier_value}"

    for attempt in range(1, MAX_ATTEMPTS + 1):
        try:
            response = session.post(f"{hapi_base_url}/Patient", json=patient,
                                    headers=headers, timeout=REQUEST_TIMEOUT_S)
            if response.status_code in (200, 201):
                return hapi_id_from_response(response)
            if response.status_code < 500:
                # 4xx: the request itself is wrong; retrying will not help
                response.raise_for_status()
            reason = f"HTTP {response.status_code}"
        except (requests.ConnectionError, requests.Timeout) as e:
            reason = type(e).__name__
        wait = min(2 ** attempt, 30)
        print(f"  attempt {attempt}/{MAX_ATTEMPTS} failed ({reason}), retrying in {wait}s")
        time.sleep(wait)
    raise RuntimeError("HAPI did not respond after several attempts. "
                       "Check HAPI and the tunnel, then run the same command again.")


def load_patients(input_dir, hapi_base_url, output_csv):
    results = []
    skipped_dead = 0
    skipped_no_patient = 0
    session = requests.Session()

    filenames = sorted(f for f in os.listdir(input_dir) if f.endswith(".json"))
    for filename in filenames:
        with open(os.path.join(input_dir, filename)) as f:
            bundle = json.load(f)

        patient = extract_patient_resource(bundle)
        if patient is None:
            skipped_no_patient += 1
            continue

        if is_deceased(patient):
            skipped_dead += 1
            continue

        synthea_id = patient.get("id")
        # Let HAPI assign its own ID instead of honouring Synthea's UUID
        patient.pop("id", None)

        hapi_id = create_patient(session, hapi_base_url, patient, synthea_identifier(patient))
        results.append(
            {
                "synthea_id": synthea_id,
                "hapi_patient_id": hapi_id,
                "source_file": filename,
            }
        )
        if len(results) % 100 == 0:
            print(f"  {len(results)} patients loaded...", flush=True)

    print(
        f"Loaded: {len(results)}, skipped (dead): {skipped_dead}, "
        f"skipped (no Patient resource): {skipped_no_patient}"
    )

    output_dir = os.path.dirname(output_csv)
    if output_dir:
        os.makedirs(output_dir, exist_ok=True)
    with open(output_csv, "w", newline="") as f:
        writer = csv.DictWriter(
            f, fieldnames=["synthea_id", "hapi_patient_id", "source_file"]
        )
        writer.writeheader()
        writer.writerows(results)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Load Synthea patients into HAPI FHIR")
    parser.add_argument("input_dir", nargs="?", default=DEFAULT_INPUT_DIR)
    parser.add_argument("--hapi-url", default=DEFAULT_HAPI_BASE_URL)
    parser.add_argument("--output", default=DEFAULT_OUTPUT_CSV)
    args = parser.parse_args()
    load_patients(args.input_dir, args.hapi_url.rstrip("/"), args.output)