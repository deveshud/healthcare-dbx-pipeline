
# Silver contract: one entry per table.
# Source is always bronze.<name>_csv. Column names are lowercase.
# Columns not listed in "types" stay STRING.

SILVER_TABLES = {
    "encounters": {
        "keys": ["id"],
        "sequence_by": ["ingested_at"],
        "types": {
            "start": "timestamp", "stop": "timestamp",
            "base_encounter_cost": "decimal(18,2)",
            "total_claim_cost": "decimal(18,2)",
            "payer_coverage": "decimal(18,2)",
        },
        "rules": {
            "valid_id":            "id IS NOT NULL",
            "valid_patient":       "patient IS NOT NULL",
            "valid_start":         "start IS NOT NULL",
            "stop_after_start":    "stop IS NULL OR stop >= start",
            "non_negative_cost":   "total_claim_cost IS NULL OR total_claim_cost >= 0",
        },
    },
    "claims": {
        "keys": ["id"],
        "sequence_by": ["ingested_at"],
        "types": {
            "servicedate": "timestamp", "currentillnessdate": "timestamp",
            "lastbilleddate1": "timestamp", "lastbilleddate2": "timestamp",
            "lastbilleddatep": "timestamp",
            "outstanding1": "decimal(18,2)", "outstanding2": "decimal(18,2)",
            "outstandingp": "decimal(18,2)",
        },
        "rules": {
            "valid_id":          "id IS NOT NULL",
            "valid_patient":     "patientid IS NOT NULL",
            "valid_servicedate": "servicedate IS NOT NULL",
        },
    },
    "claims_transactions": {
        "keys": ["id"],
        "sequence_by": ["ingested_at"],
        "null_values": {
            "todate": "1970-01-01T00:00:00Z",   # Unix epoch = source placeholder for "unknown"
        },
        "types": {
            "fromdate": "timestamp", "todate": "timestamp",
            "amount": "decimal(18,2)", "payments": "decimal(18,2)",
            "adjustments": "decimal(18,2)", "transfers": "decimal(18,2)",
            "outstanding": "decimal(18,2)", "unitamount": "decimal(18,2)",
            "units": "int",
        },
        "rules": {
            "valid_id":       "id IS NOT NULL",
            "valid_claim":    "claimid IS NOT NULL",
            "valid_fromdate": "fromdate IS NOT NULL",
            "todate_after_fromdate": "todate IS NULL OR todate >= fromdate",
        },
    },
    "providers": {
        "keys": ["id"],
        "sequence_by": ["snapshot_date", "ingested_at"],
        "types": {
            "lat": "double", "lon": "double",
            "utilization": "int", "snapshot_date": "date",
        },
        "scd_type": 2,
        "history_columns": ["organization", "name", "speciality", "address", "city", "state", "zip", "lat", "lon"],
        "rules": {
            "valid_id":       "id IS NOT NULL",
            "valid_snapshot": "snapshot_date IS NOT NULL",
        },
    },
    "organizations": {
        "keys": ["id"],
        "sequence_by": ["snapshot_date", "ingested_at"],
        "types": {
            "lat": "double", "lon": "double", "revenue": "decimal(18,2)",
            "utilization": "int", "snapshot_date": "date",
        },
        "scd_type": 2,
        "history_columns": ["name", "address", "city", "state", "zip", "lat", "lon", "phone"],
        "rules": {
            "valid_id":       "id IS NOT NULL",
            "valid_snapshot": "snapshot_date IS NOT NULL",
        },
    },
    "payers": {
        "keys": ["id"],
        "sequence_by": ["snapshot_date", "ingested_at"],
        "types": {
            "qols_avg": "double",
            "amount_covered": "decimal(18,2)", "amount_uncovered": "decimal(18,2)",
            "revenue": "decimal(18,2)",
            "covered_encounters": "int", "uncovered_encounters": "int",
            "covered_medications": "int", "uncovered_medications": "int",
            "covered_procedures": "int", "uncovered_procedures": "int",
            "covered_immunizations": "int", "uncovered_immunizations": "int",
            "unique_customers": "int", "member_months": "int",
            "snapshot_date": "date",
        },
        "scd_type": 2,
        "history_columns": ["name", "ownership", "address", "city", "state_headquartered", "zip", "phone"],
        "rules": {
            "valid_id":       "id IS NOT NULL",
            "valid_snapshot": "snapshot_date IS NOT NULL",
            "valid_name":     "name IS NOT NULL",
        },
    },
        "allergies": {
        "keys": None,
        "sequence_by": ["ingested_at"],
        "types": {"start": "date", "stop": "date"},
        "rules": {
            "valid_patient":    "patient IS NOT NULL",
            "valid_start":      "start IS NOT NULL",
            "stop_after_start": "stop IS NULL OR stop >= start",
        },
    },
    "careplans": {
        "keys": ["id"],
        "sequence_by": ["ingested_at"],
        "types": {"start": "date", "stop": "date"},
        "rules": {
            "valid_id":         "id IS NOT NULL",
            "valid_patient":    "patient IS NOT NULL",
            "valid_start":      "start IS NOT NULL",
            "stop_after_start": "stop IS NULL OR stop >= start",
        },
    },
    "conditions": {
        "keys": None,
        "sequence_by": ["ingested_at"],
        "types": {"start": "date", "stop": "date"},
        "rules": {
            "valid_patient":    "patient IS NOT NULL",
            "valid_start":      "start IS NOT NULL",
            "stop_after_start": "stop IS NULL OR stop >= start",
        },
    },
    "devices": {
        "keys": None,
        "sequence_by": ["ingested_at"],
        "types": {"start": "timestamp", "stop": "timestamp"},
        "rules": {
            "valid_patient":    "patient IS NOT NULL",
            "valid_start":      "start IS NOT NULL",
            "stop_after_start": "stop IS NULL OR stop >= start",
        },
    },
    "imaging_studies": {
        "keys": ["id", "instance_uid"],
        "sequence_by": ["ingested_at"],
        "types": {"date": "timestamp"},
        "rules": {
            "valid_id":       "id IS NOT NULL",
            "valid_instance": "instance_uid IS NOT NULL",
            "valid_patient":  "patient IS NOT NULL",
            "valid_date":     "date IS NOT NULL",
        },
    },
    "immunizations": {
        "keys": None,
        "sequence_by": ["ingested_at"],
        "types": {"date": "timestamp", "base_cost": "decimal(18,2)"},
        "rules": {
            "valid_patient":     "patient IS NOT NULL",
            "valid_date":        "date IS NOT NULL",
            "non_negative_cost": "base_cost IS NULL OR base_cost >= 0",
        },
    },
    "medications": {
        "keys": None,
        "sequence_by": ["ingested_at"],
        "types": {
            "start": "timestamp", "stop": "timestamp",
            "base_cost": "decimal(18,2)", "payer_coverage": "decimal(18,2)",
            "totalcost": "decimal(18,2)", "dispenses": "int",
        },
        "rules": {
            "valid_patient":    "patient IS NOT NULL",
            "valid_start":      "start IS NOT NULL",
            "stop_after_start": "stop IS NULL OR stop >= start",
        },
    },
    "observations": {
        "keys": None,
        "sequence_by": ["ingested_at"],
        "types": {"date": "timestamp"},   # value stays STRING: 117K of 302K values are text, not numbers
        "rules": {
            "valid_patient": "patient IS NOT NULL",
            "valid_date":    "date IS NOT NULL",
        },
    },
    "payer_transitions": {
        "keys": None,
        "sequence_by": ["ingested_at"],
        "types": {"start_date": "timestamp", "end_date": "timestamp"},
        "rules": {
            "valid_patient":   "patient IS NOT NULL",
            "valid_start":     "start_date IS NOT NULL",
            "end_after_start": "end_date IS NULL OR end_date >= start_date",
        },
    },
    "procedures": {
        "keys": None,
        "sequence_by": ["ingested_at"],
        "types": {"start": "timestamp", "stop": "timestamp", "base_cost": "decimal(18,2)"},
        "rules": {
            "valid_patient":    "patient IS NOT NULL",
            "valid_start":      "start IS NOT NULL",
            "stop_after_start": "stop IS NULL OR stop >= start",
        },
    },
    "patients": {
        "keys": ["id"],
        "sequence_by": ["snapshot_date", "ingested_at"],
        "types": {
            "birthdate": "date", "deathdate": "date",
            "lat": "double", "lon": "double",
            "healthcare_expenses": "decimal(18,2)", "healthcare_coverage": "decimal(18,2)",
            "income": "int", "snapshot_date": "date",
        },
        "rules": {
            "valid_id":            "id IS NOT NULL",
            "valid_snapshot":      "snapshot_date IS NOT NULL",
            "valid_birthdate":     "birthdate IS NOT NULL AND birthdate <= snapshot_date",
            "death_after_birth":   "deathdate IS NULL OR deathdate >= birthdate",
            "valid_gender":        "gender IN ('M', 'F')",
        },
        "scd_type": 2,
        "history_columns": ["address", "city", "county", "zip", "lat", "lon", "marital", "income", "last", "deathdate"],
    },
}