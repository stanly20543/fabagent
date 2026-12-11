

DATASET_RULES = {
    "products": {
        "required_columns": ["product_id", "product_name", "tech_node", "die_per_wafer"],
        "not_null_columns": ["product_id", "product_name", "tech_node", "die_per_wafer"],
        "unique_key": ["product_id"],
    },
    "lots": {
        "required_columns": ["lot_id", "product_id", "lot_type", "priority", "wafer_count", "lot_start_date"],
        "not_null_columns": ["lot_id", "product_id", "lot_type", "priority", "wafer_count", "lot_start_date"],
        "unique_key": ["lot_id"],
    },
    "wafers": {
        "required_columns": ["wafer_id", "lot_id"],
        "not_null_columns": ["wafer_id", "lot_id"],
        "unique_key": ["wafer_id"],
    },
    "lot_step_history": {
        "required_columns": ["lot_id", "step_seq", "step_name", "step_type", "equipment_id", "start_time", "end_time", "status"],
        "not_null_columns": ["lot_id", "step_seq", "step_name", "step_type", "equipment_id", "start_time", "end_time", "status"],
        "unique_key": ["lot_id", "step_seq"],
    },
    "spc_measurements": {
        "required_columns": ["measurement_id", "wafer_id", "lot_id", "step_seq", "step_name", "parameter_name", "parameter_value", "target", "lsl", "usl", "measured_at"],
        "not_null_columns": ["measurement_id", "wafer_id", "lot_id", "step_seq", "step_name", "parameter_name", "parameter_value", "target", "lsl", "usl", "measured_at"],
        "unique_key": ["measurement_id"],
    },
    "defect_inspections": {
        "required_columns": ["defect_id", "wafer_id", "defect_type", "x_coord_mm", "y_coord_mm", "size_um", "inspection_step"],
        "not_null_columns": ["defect_id", "wafer_id", "defect_type", "x_coord_mm", "y_coord_mm", "size_um", "inspection_step"],
        "unique_key": ["defect_id"],
    },
    "final_test": {
        "required_columns": ["wafer_id", "lot_id", "die_total", "die_pass", "die_fail", "yield_pct", "test_date"],
        "not_null_columns": ["wafer_id", "lot_id", "die_total", "die_pass", "die_fail", "yield_pct", "test_date"],
        "unique_key": ["wafer_id", "lot_id"],
    }
}