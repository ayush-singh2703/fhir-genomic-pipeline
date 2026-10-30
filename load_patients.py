"""
One-time loader: Synthea FHIR bundles -> HAPI FHIR server.

Run from the project root (fhir-genomic-pipeline/) with the venv active
and HAPI running:

    python load_patients.py                       # uses the sample folder
    python load_patients.py /path/to/output/fhir  # full dataset

Skips deceased patients and any bundle without a Patient resource
(e.g. hospital/practitioner bundles), POSTs each live Patient to HAPI,
and writes test-data/patient-ids.csv mapping Synthea ID -> HAPI ID.
"""
import csv
import json
import os
import sys

import requests

DEFAULT_INPUT_DIR = "test-data/patients/raw-sample"
HAPI_BASE_URL = "http://localhost:8081/fhir"
OUTPUT_CSV = "test-data/patient-ids.csv"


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


def load_patients(input_dir):
    results = []
    skipped_dead = 0
    skipped_no_patient = 0

    for filename in sorted(os.listdir(input_dir)):
        if not filename.endswith(".json"):
            continue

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

        response = requests.post(
            f"{HAPI_BASE_URL}/Patient",
            json=patient,
            headers={
                "Content-Type": "application/fhir+json",
                "Accept": "application/fhir+json",
            },
        )
        response.raise_for_status()
        hapi_id = response.json()["id"]

        results.append(
            {
                "synthea_id": synthea_id,
                "hapi_patient_id": hapi_id,
                "source_file": filename,
            }
        )

    print(
        f"Loaded: {len(results)}, skipped (dead): {skipped_dead}, "
        f"skipped (no Patient resource): {skipped_no_patient}"
    )

    os.makedirs(os.path.dirname(OUTPUT_CSV), exist_ok=True)
    with open(OUTPUT_CSV, "w", newline="") as f:
        writer = csv.DictWriter(
            f, fieldnames=["synthea_id", "hapi_patient_id", "source_file"]
        )
        writer.writeheader()
        writer.writerows(results)


if __name__ == "__main__":
    input_dir = sys.argv[1] if len(sys.argv) > 1 else DEFAULT_INPUT_DIR
    load_patients(input_dir)