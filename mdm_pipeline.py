"""
Healthcare Facility MDM Pipeline
---------------------------------
End-to-end Master Data Management pipeline for reconciling duplicate
healthcare facility records across multiple source systems into a single
trusted golden record. Designed to mirror J&J's site and product mastering
workflow.

Stages:
    1. Ingest  - Load raw records from JSON, CSV, or Excel
    2. Cleanse - Standardize fields, fix formats, impute missing values
    3. Dedupe  - Block + compare + cluster duplicates using NPI and fuzzy name matching
    4. Master  - Elect the golden record from each duplicate cluster
    5. Export  - Write structured output to JSON, CSV, and Excel
"""

import pandas as pd
import json
import os
import re
import itertools
import hashlib
from datetime import datetime
import openpyxl


# Stage 1: Ingest

def ingest_data(file_path):
    """Load raw records from JSON, CSV, or Excel into a DataFrame."""
    if file_path.endswith(".json"):
        with open(file_path) as f:
            json_data = json.load(f)
            df = pd.DataFrame(json_data)
    elif file_path.endswith(".csv"):
        df = pd.read_csv(file_path)
    elif file_path.endswith(".xlsx"):
        df = pd.read_excel(file_path)
    else:
        raise ValueError(f"Unsupported file type: {file_path}")

    df['Record_ID'] = range(len(df))
    print(f"Loaded {len(df)} records from {file_path}")
    print(f"Source systems: {df['source_system'].unique().tolist()}")
    print(f"Columns: {list(df.columns)}")
    return df


# Stage 2: Cleanse

state_map = {
    "alabama": "AL", "al": "AL", "alaska": "AK", "ak": "AK",
    "arizona": "AZ", "az": "AZ", "arkansas": "AR", "ar": "AR",
    "california": "CA", "ca": "CA", "colorado": "CO", "co": "CO",
    "connecticut": "CT", "ct": "CT", "delaware": "DE", "de": "DE",
    "florida": "FL", "fl": "FL", "georgia": "GA", "ga": "GA",
    "hawaii": "HI", "hi": "HI", "idaho": "ID", "id": "ID",
    "illinois": "IL", "il": "IL", "indiana": "IN", "in": "IN",
    "iowa": "IA", "ia": "IA", "kansas": "KS", "ks": "KS",
    "kentucky": "KY", "ky": "KY", "louisiana": "LA", "la": "LA",
    "maine": "ME", "me": "ME", "maryland": "MD", "md": "MD",
    "massachusetts": "MA", "ma": "MA", "michigan": "MI", "mi": "MI",
    "minnesota": "MN", "mn": "MN", "mississippi": "MS", "ms": "MS",
    "missouri": "MO", "mo": "MO", "montana": "MT", "mt": "MT",
    "nebraska": "NE", "ne": "NE", "nevada": "NV", "nv": "NV",
    "new hampshire": "NH", "nh": "NH", "new jersey": "NJ", "nj": "NJ",
    "new mexico": "NM", "nm": "NM", "new york": "NY", "ny": "NY",
    "north carolina": "NC", "nc": "NC", "north dakota": "ND", "nd": "ND",
    "ohio": "OH", "oh": "OH", "oklahoma": "OK", "ok": "OK",
    "oregon": "OR", "or": "OR", "pennsylvania": "PA", "pa": "PA",
    "rhode island": "RI", "ri": "RI", "south carolina": "SC", "sc": "SC",
    "south dakota": "SD", "sd": "SD", "tennessee": "TN", "tn": "TN",
    "texas": "TX", "tx": "TX", "utah": "UT", "ut": "UT",
    "vermont": "VT", "vt": "VT", "virginia": "VA", "va": "VA",
    "washington": "WA", "wa": "WA", "west virginia": "WV", "wv": "WV",
    "wisconsin": "WI", "wi": "WI", "wyoming": "WY", "wy": "WY",
}

address_map = {
    "street": "St", "avenue": "Ave", "boulevard": "Blvd",
    "drive": "Dr", "road": "Rd", "lane": "Ln",
    "suite": "Ste", "parkway": "Pkwy",
}

facility_type_map = {
    "hosp": "Hospital",
    "asc": "Ambulatory Surgery Center",
    "clinic": "Outpatient Clinic",
}


def normalize_name(value):
    """Title-case and strip whitespace from a facility name."""
    if pd.isna(value):
        return None
    return value.strip().title()


def normalize_name_for_match(value):
    """
    Aggressively normalize a facility name for deduplication matching.
    Removes legal suffixes, punctuation, and extra whitespace.
    """
    if pd.isna(value):
        return None
    name = value.strip().lower()
    name = re.sub(
        r'\b(llc|inc|corp|ltd|group|center|the|medical|health|st\.?|saint)\b',
        "", name
    )
    name = re.sub(r'[^\w\s]', '', name)
    name = re.sub(r'\s+', ' ', name).strip()
    return name


def normalize_phone(value):
    """Strip all formatting and return a consistent (XXX) XXX-XXXX format."""
    if pd.isna(value):
        return None
    digits = re.sub(r'\D', '', str(value))
    if digits.startswith('1') and len(digits) == 11:
        digits = digits[1:]
    if len(digits) == 10:
        return f"({digits[:3]}) {digits[3:6]}-{digits[6:]}"
    return str(value).strip()


def normalize_state(value):
    """Standardize state to 2-letter uppercase abbreviation."""
    if pd.isna(value):
        return None
    return state_map.get(value.strip().lower(), None)


def normalize_address(value):
    """Standardize common address abbreviations."""
    if pd.isna(value):
        return None
    normalized = value.strip().lower()
    for full, abbr in address_map.items():
        normalized = re.sub(full, abbr, normalized, flags=re.IGNORECASE)
    return normalized.title()


def normalize_npi(value):
    """Strip whitespace and return NPI as a clean string."""
    if pd.isna(value):
        return None
    return str(value).strip()


def facility_type_standardization(value):
    """Map abbreviated or inconsistent facility types to a controlled vocabulary."""
    if pd.isna(value):
        return None
    for key, mapped_value in facility_type_map.items():
        if key in value.lower():
            return mapped_value
    return value.title()


def cleanse(df):
    """Standardize all fields, impute missing values, and compute DQ scores."""
    df['facility_name']       = df['facility_name'].apply(normalize_name)
    df['facility_name_match'] = df['facility_name'].apply(normalize_name_for_match)
    df['facility_type']       = df['facility_type'].apply(facility_type_standardization)
    df['phone']               = df['phone'].apply(normalize_phone)
    df['state']               = df['state'].apply(normalize_state)
    df['address']             = df['address'].apply(normalize_address)
    df['city']                = df['city'].apply(
        lambda x: x.strip().title() if pd.notna(x) else None
    )
    df['zip_code']            = df['zip_code'].apply(
        lambda x: str(x).strip()[:5] if pd.notna(x) else None
    )
    df['email']               = df['email'].apply(
        lambda x: x.strip().lower() if pd.notna(x) else None
    )
    df['npi']                 = df['npi'].apply(normalize_npi)

    df['specialty'].fillna("General Practice", inplace=True)
    df['active'].fillna(True, inplace=True)

    df['Dq_Missing_Zip']   = df['zip_code'].isna()
    df['Dq_Missing_Email'] = df['email'].isna()
    df['Dq_Missing_NPI']   = df['npi'].isna()
    df['Dq_Invalid_NPI']   = df['npi'].str.len() != 10

    dq_cols = ['Dq_Missing_Zip', 'Dq_Missing_Email', 'Dq_Missing_NPI', 'Dq_Invalid_NPI']
    df['Dq_Score'] = (100 - df[dq_cols].sum(axis=1) * 25).clip(0, 100)
    return df


# Stage 3: Deduplicate

def simple_ratio(s1, s2):
    """Character-overlap similarity between two strings (Jaccard index)."""
    if pd.isna(s1) or pd.isna(s2):
        return 0.0
    set1, set2 = set(s1), set(s2)
    union = set1 | set2
    if len(union) == 0:
        return 0.0
    return len(set1 & set2) / len(union)


def token_sort_ratio(s1, s2):
    """Token-sorted similarity — handles word-order variations in facility names."""
    if not s1 or not s2:
        return 0.0
    t1 = " ".join(sorted(s1.split()))
    t2 = " ".join(sorted(s2.split()))
    return simple_ratio(t1, t2)


def compute_match_score(r1, r2):
    """
    Multi-attribute match score between two records (0-1).
    Weights: NPI exact match (0.60), name fuzzy (0.25), state (0.10), zip (0.05).
    """
    score = 0

    npi1 = r1.get("npi", None)
    npi2 = r2.get("npi", None)
    if (npi1 and npi2) and npi1 == npi2:
        score += 0.60

    n1 = r1.get("facility_name_match", "")
    n2 = r2.get("facility_name_match", "")
    if n1 and n2:
        name_sim = max(simple_ratio(n1, n2), token_sort_ratio(n1, n2))
        score += name_sim * 0.25

    s1 = r1.get("state", None)
    s2 = r2.get("state", None)
    if (s1 and s2) and s1 == s2:
        score += 0.10

    z1 = r1.get("zip_code", None)
    z2 = r2.get("zip_code", None)
    if (z1 and z2) and z1 == z2:
        score += 0.05

    return score


def find(x, parent):
    """Find the root of a cluster using recursive path traversal."""
    if parent[x] == x:
        return x
    return find(parent[x], parent)


def union(x, y, parent):
    """Merge two clusters by linking their roots."""
    parent[find(x, parent)] = find(y, parent)


def deduplicate(df, threshold=0.72):
    """
    Identify and cluster duplicate records using blocking and pairwise comparison.

    Blocking key: state + first 3 characters of normalized facility name.
    Match threshold: 0.72 — balances precision and recall across name variations.
    Returns: (clustered_df, lineage_df)
    """
    parent = {record_id: record_id for record_id in df['Record_ID']}
    df['Block_Key'] = df['state'] + df['facility_name_match'].str[:3]

    matched_pairs = []
    for block_key, group in df.groupby("Block_Key"):
        pair_matching = itertools.combinations(group.to_dict('records'), 2)
        for r1, r2 in pair_matching:
            score = compute_match_score(r1, r2)
            if score > threshold:
                matched_pairs.append((r1['Record_ID'], r2['Record_ID']))
                union(r1['Record_ID'], r2['Record_ID'], parent)

    df['Cluster_ID'] = df['Record_ID'].apply(lambda x: find(x, parent))

    cluster_map = {}
    def get_cluster_id(root):
        if root not in cluster_map:
            cluster_map[root] = f"CLU-{hashlib.md5(str(root).encode()).hexdigest()[:8].upper()}"
        return cluster_map[root]

    df['Cluster_ID'] = df['Cluster_ID'].apply(get_cluster_id)

    lineage_records = []
    for _, row in df.iterrows():
        lineage_records.append({
            "Cluster_ID":    row['Cluster_ID'],
            "Record_ID":     row['Record_ID'],
            "Source_System": row['source_system'],
            "DQ_Score":      row['Dq_Score'],
            "is_golden":     False,
        })

    lineage_df = pd.DataFrame(lineage_records)
    print(f"Unique clusters: {df['Cluster_ID'].nunique()} | Duplicate pairs found: {len(matched_pairs)}")
    return df, lineage_df


# Stage 4: Golden Record Election

def elect_golden_records(df, lineage_records_df):
    """
    For each cluster, elect the highest-quality record as the golden master.

    Election priority: DQ score -> source system trust -> most recent created_date.
    Associated products are merged across all records in the cluster.
    Returns: (master_df, lineage_df)
    """
    source_priority = {
        "CMS_FEED": 5,
        "ERP": 4,
        "CRM": 3,
        "LEGACY_DB": 2,
        "MANUAL_ENTRY": 1,
    }

    df['Source_priority'] = df["source_system"].map(source_priority)
    golden_records = []

    for cluster_id, group in df.groupby(df['Cluster_ID']):
        sorted_group = group.sort_values(
            ['Dq_Score', 'Source_priority', 'created_date'],
            ascending=[False, False, False]
        )
        elected_record = sorted_group.iloc[0]
        golden = elected_record.copy()

        all_products = []
        for _, row in group.iterrows():
            prods = row.get("associated_products", [])
            if isinstance(prods, list):
                all_products.extend(prods)
        golden['associated_products'] = list(set(all_products))

        golden['cluster_size']     = len(group)
        golden['source_systems']   = list(group['source_system'].unique())
        golden['is_golden_record'] = True
        golden['master_id']        = (
            f"MST-{hashlib.sha256(str(cluster_id).encode()).hexdigest()[:12].upper()}"
        )
        golden['mastered_at'] = datetime.utcnow().isoformat() + "Z"
        golden_records.append(golden.to_dict())

        lineage_records_df.loc[
            (lineage_records_df['Cluster_ID'] == cluster_id) &
            (lineage_records_df['Record_ID'] == golden['Record_ID']),
            'is_golden'
        ] = True

    master_df = pd.DataFrame(golden_records)
    return master_df, lineage_records_df


# Stage 5: Export

EXPORT_COLS = [
    'record_id', 'npi', 'facility_name', 'facility_type', 'specialty',
    'address', 'city', 'state', 'zip_code', 'phone', 'email',
    'source_system', 'active', 'created_date', 'Cluster_ID',
    'cluster_size', 'source_systems', 'Dq_Score', 'is_golden_record',
    'master_id', 'mastered_at', 'associated_products',
]


def export_df(golden_df, lineage_df):
    """Export golden records and lineage table to CSV, JSON, and Excel."""
    golden_df = golden_df[[col for col in EXPORT_COLS if col in golden_df.columns]]

    os.makedirs("data/output", exist_ok=True)
    golden_df.to_csv("data/output/golden_records.csv", index=False)
    golden_df.to_json("data/output/golden_records.json", orient="records", indent=2)
    golden_df.to_excel("data/output/golden_records.xlsx", index=False, engine="openpyxl")

    lineage_df.to_csv("data/output/lineage_records.csv", index=False)
    lineage_df.to_json("data/output/lineage_records.json", orient="records", indent=2)
    lineage_df.to_excel("data/output/lineage_records.xlsx", index=False, engine="openpyxl")

    print(f"Exported golden records: {len(golden_df)} records")
    print(f"Exported lineage records: {len(lineage_df)} records")


# Main

if __name__ == "__main__":
    t0 = datetime.utcnow()

    df_raw                   = ingest_data("data/raw/cms_providers_raw.json")
    df_clean                 = cleanse(df_raw)
    df_clustered, lineage_df = deduplicate(df_clean)
    golden_df, lineage_df    = elect_golden_records(df_clustered, lineage_df)
    export_df(golden_df, lineage_df)

    elapsed = (datetime.utcnow() - t0).total_seconds()
    print(f"Pipeline complete — {len(golden_df)} golden records in {elapsed:.2f}s")