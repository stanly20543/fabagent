"""
P1 Wafer Yield Pipeline - Simulation Data Generator
Generates synthetic semiconductor MES-style data across the full flow:
products -> lots -> wafers -> process_steps (equipment) -> SPC measurements
-> defect inspections -> final test / yield / bin data

Designed to feed a dbt staging -> intermediate -> marts pipeline with
Cpk/SPC logic, matching the P1 portfolio project structure.

Includes intentional real-world messiness (nulls, dupes, outliers,
inconsistent formatting) so the staging layer has actual data quality
work to do.
"""

import numpy as np
import pandas as pd
from datetime import datetime, timedelta
import random
import uuid
import os

random.seed(42)
np.random.seed(42)

OUT_DIR = os.getenv("DATA_OUTPUT_DIR", "./data/raw")
os.makedirs(OUT_DIR, exist_ok=True)

# ---------------------------------------------------------------------
# CONFIG
# ---------------------------------------------------------------------
N_LOTS = 60
WAFERS_PER_LOT = 25
START_DATE = datetime(2025, 1, 1)
SIM_DAYS = 180

PRODUCTS = [
    {"product_id": "PRD-A100", "product_name": "Logic-28nm-A", "tech_node": "28nm", "die_per_wafer": 850},
    {"product_id": "PRD-B200", "product_name": "Power-MOSFET-B", "tech_node": "0.18um", "die_per_wafer": 420},
    {"product_id": "PRD-C300", "product_name": "RF-SOI-C", "tech_node": "45nm", "die_per_wafer": 610},
]

# Process flow: step_seq, step_name, step_type, tool family
PROCESS_FLOW = [
    (10, "Photolithography - Layer1", "Litho", "ASML-XT"),
    (20, "PVD Metal Deposition", "Deposition", "PVD-Endura"),
    (30, "Dry Etch", "Etch", "Etch-Centris"),
    (40, "Ion Implant", "Implant", "Implant-VIISta"),
    (50, "CMP Planarization", "CMP", "CMP-Reflexion"),
    (60, "Diffusion Anneal", "Diffusion", "Furnace-A400"),
    (70, "Final Metrology Inspection", "Metrology", "KLA-Surfscan"),
]

# SPC parameters measured at specific steps, with target/USL/LSL (typical fab-style specs)
SPC_PARAMS = {
    "PVD Metal Deposition": [
        {"parameter_name": "film_thickness_A", "target": 1200, "lsl": 1140, "usl": 1260, "std": 18},
        {"parameter_name": "sheet_resistance_ohm_sq", "target": 0.45, "lsl": 0.40, "usl": 0.50, "std": 0.012},
    ],
    "Dry Etch": [
        {"parameter_name": "critical_dimension_nm", "target": 32.0, "lsl": 30.5, "usl": 33.5, "std": 0.35},
        {"parameter_name": "etch_rate_A_min", "target": 850, "lsl": 800, "usl": 900, "std": 14},
    ],
    "CMP Planarization": [
        {"parameter_name": "post_cmp_thickness_A", "target": 900, "lsl": 850, "usl": 950, "std": 12},
        {"parameter_name": "dishing_nm", "target": 5.0, "lsl": 0.0, "usl": 12.0, "std": 2.1},
    ],
    "Diffusion Anneal": [
        {"parameter_name": "junction_depth_nm", "target": 65, "lsl": 60, "usl": 70, "std": 1.6},
    ],
}

DEFECT_TYPES = ["Particle", "Scratch", "Void", "Bridging", "Missing_Pattern", "Contamination"]

EQUIPMENT_CHAMBERS = {tool: [f"{tool}-CH{c}" for c in range(1, 4)] for _, _, _, tool in PROCESS_FLOW}

# ---------------------------------------------------------------------
# 1. PRODUCTS
# ---------------------------------------------------------------------
products_df = pd.DataFrame(PRODUCTS)

# ---------------------------------------------------------------------
# 2. LOTS
# ---------------------------------------------------------------------
lot_rows = []
lot_ids = []
for i in range(N_LOTS):
    product = random.choice(PRODUCTS)
    lot_id = f"LOT{2500 + i}"
    lot_ids.append((lot_id, product["product_id"]))
    start_offset = random.randint(0, SIM_DAYS - 10)
    lot_rows.append({
        "lot_id": lot_id,
        "product_id": product["product_id"],
        "lot_type": random.choices(["Production", "Engineering", "Hot_Lot"], weights=[0.82, 0.13, 0.05])[0],
        "priority": random.choices([1, 2, 3], weights=[0.1, 0.3, 0.6])[0],
        "wafer_count": WAFERS_PER_LOT,
        "lot_start_date": (START_DATE + timedelta(days=start_offset)).strftime("%Y-%m-%d %H:%M:%S"),
    })
lots_df = pd.DataFrame(lot_rows)

# ---------------------------------------------------------------------
# 3. WAFERS
# ---------------------------------------------------------------------
wafer_rows = []
wafer_ids_by_lot = {}
for lot_id, product_id in lot_ids:
    wids = []
    for slot in range(1, WAFERS_PER_LOT + 1):
        wafer_id = f"{lot_id}.{slot:02d}"
        wids.append((wafer_id, slot))
        wafer_rows.append({
            "wafer_id": wafer_id,
            "lot_id": lot_id,
            "slot_number": slot,
        })
    wafer_ids_by_lot[lot_id] = wids
wafers_df = pd.DataFrame(wafer_rows)

# ---------------------------------------------------------------------
# 4. LOT STEP HISTORY (equipment routing) + some scrapped lots at a step
# ---------------------------------------------------------------------
step_history_rows = []
lot_scrap_step = {}  # lot_id -> step_seq where a partial scrap event happens (or None)

for lot_id, product_id in lot_ids:
    lot_start = datetime.strptime(
        lots_df.loc[lots_df.lot_id == lot_id, "lot_start_date"].values[0], "%Y-%m-%d %H:%M:%S"
    )
    cursor = lot_start
    scrap_step = random.choice([None, None, None, None, random.choice([s[0] for s in PROCESS_FLOW])])
    lot_scrap_step[lot_id] = scrap_step

    for step_seq, step_name, step_type, tool in PROCESS_FLOW:
        equipment_id = random.choice(EQUIPMENT_CHAMBERS[tool])
        duration_min = random.randint(35, 240)
        end_time = cursor + timedelta(minutes=duration_min)
        status = "COMPLETE"
        step_history_rows.append({
            "lot_id": lot_id,
            "step_seq": step_seq,
            "step_name": step_name,
            "step_type": step_type,
            "equipment_id": equipment_id,
            "start_time": cursor.strftime("%Y-%m-%d %H:%M:%S"),
            "end_time": end_time.strftime("%Y-%m-%d %H:%M:%S"),
            "status": status,
        })
        # occasionally inject a duplicate scan record (real MES artifact)
        if random.random() < 0.015:
            step_history_rows.append(step_history_rows[-1].copy())
        cursor = end_time + timedelta(minutes=random.randint(30, 400))  # queue time between steps
        if scrap_step == step_seq:
            break

step_history_df = pd.DataFrame(step_history_rows)

# ---------------------------------------------------------------------
# 5. SPC MEASUREMENTS (per wafer, per relevant step)
# ---------------------------------------------------------------------
spc_rows = []
for lot_id, product_id in lot_ids:
    scrap_step = lot_scrap_step[lot_id]
    completed_steps = [s for s in PROCESS_FLOW if scrap_step is None or s[0] <= scrap_step]
    for wafer_id, slot in wafer_ids_by_lot[lot_id]:
        for step_seq, step_name, step_type, tool in completed_steps:
            if step_name not in SPC_PARAMS:
                continue
            for param in SPC_PARAMS[step_name]:
                # inject occasional process drift/outlier (5% of measurements)
                if random.random() < 0.05:
                    value = np.random.normal(param["target"], param["std"] * 4)
                else:
                    value = np.random.normal(param["target"], param["std"])
                # # inject missing values (2%)
                # if random.random() < 0.02:
                #     value = None
                spc_rows.append({
                    "measurement_id": str(uuid.uuid4())[:8],
                    "wafer_id": wafer_id,
                    "lot_id": lot_id,
                    "step_seq": step_seq,
                    "step_name": step_name,
                    "parameter_name": param["parameter_name"],
                    "parameter_value": round(value, 3) if value is not None else None,
                    "target": param["target"],
                    "lsl": param["lsl"],
                    "usl": param["usl"],
                    "measured_at": (START_DATE + timedelta(days=random.randint(0, SIM_DAYS))).strftime("%Y-%m-%d %H:%M:%S"),
                })
spc_df = pd.DataFrame(spc_rows)

# ---------------------------------------------------------------------
# 6. DEFECT INSPECTION DATA (subset of wafers get defect scans)
# ---------------------------------------------------------------------
defect_rows = []
for lot_id, product_id in lot_ids:
    for wafer_id, slot in wafer_ids_by_lot[lot_id]:
        if random.random() < 0.7:  # 70% of wafers get inspected
            n_defects = np.random.poisson(3)
            for _ in range(n_defects):
                defect_rows.append({
                    "defect_id": str(uuid.uuid4())[:8],
                    "wafer_id": wafer_id,
                    "defect_type": random.choice(DEFECT_TYPES),
                    "x_coord_mm": round(random.uniform(-100, 100), 2),
                    "y_coord_mm": round(random.uniform(-100, 100), 2),
                    "size_um": round(np.random.exponential(0.8), 3),
                    "inspection_step": "Final Metrology Inspection",
                })
defects_df = pd.DataFrame(defect_rows)

# ---------------------------------------------------------------------
# 7. FINAL TEST / YIELD DATA
# ---------------------------------------------------------------------
product_die = {p["product_id"]: p["die_per_wafer"] for p in PRODUCTS}
final_test_rows = []
for lot_id, product_id in lot_ids:
    scrap_step = lot_scrap_step[lot_id]
    die_total = product_die[product_id]
    for wafer_id, slot in wafer_ids_by_lot[lot_id]:
        if scrap_step is not None:
            # scrapped wafers never reach test
            continue
        n_defects = len(defects_df[defects_df.wafer_id == wafer_id])
        base_yield = np.random.normal(0.91, 0.05)
        defect_penalty = min(n_defects * 0.015, 0.3)
        yield_pct = max(0.05, min(0.99, base_yield - defect_penalty))
        die_pass = int(die_total * yield_pct)
        die_fail = die_total - die_pass
        final_test_rows.append({
            "wafer_id": wafer_id,
            "lot_id": lot_id,
            "die_total": die_total,
            "die_pass": die_pass,
            "die_fail": die_fail,
            "yield_pct": round(yield_pct * 100, 2),
            "test_date": (START_DATE + timedelta(days=random.randint(0, SIM_DAYS) + 20)).strftime("%Y-%m-%d"),
        })
final_test_df = pd.DataFrame(final_test_rows)

# inject a few formatting inconsistencies into wafer_id (trailing whitespace / lowercase)
# to simulate real MES export quirks - good staging-layer test fodder
messy_idx = final_test_df.sample(frac=0.01, random_state=1).index
final_test_df.loc[messy_idx, "wafer_id"] = final_test_df.loc[messy_idx, "wafer_id"].str.lower() + " "

# ---------------------------------------------------------------------
# WRITE CSVs
# ---------------------------------------------------------------------
products_df.to_csv(f"{OUT_DIR}/products.csv", index=False)
lots_df.to_csv(f"{OUT_DIR}/lots.csv", index=False)
wafers_df.to_csv(f"{OUT_DIR}/wafers.csv", index=False)
step_history_df.to_csv(f"{OUT_DIR}/lot_step_history.csv", index=False)
spc_df.to_csv(f"{OUT_DIR}/spc_measurements.csv", index=False)
defects_df.to_csv(f"{OUT_DIR}/defect_inspections.csv", index=False)
final_test_df.to_csv(f"{OUT_DIR}/final_test.csv", index=False)

print("Row counts:")
for name, df in [
    ("products", products_df), ("lots", lots_df), ("wafers", wafers_df),
    ("lot_step_history", step_history_df), ("spc_measurements", spc_df),
    ("defect_inspections", defects_df), ("final_test", final_test_df),
]:
    print(f"  {name}: {len(df)}")
