# Field Dictionary

## Header

- `packing_list_no`  
  Document reference from the left header block.
- `trade_terms`
- `credit_terms`
- `carrier`
- `reason_for_export`
- `terms_of_trade`
- `total_gross_weight_kg`
- `total_net_weight_kg`
- `total_value_gbp`
- `package_count`
- `package_uom`

## Parties

### `consignee`
Named receiver from the left middle party block.

### `deliver_to`
Ship-to party from the right middle block.

### `consignor`
Legal exporter / consignor resolved using precedence:
1. explicit consignor
2. footer exporter name
3. footer registered office name
4. master data

## Lines

- `full_code`
- `st_code`
- `description_raw`
- `description_norm`
- `location`
- `qty`
- `uom_raw`
- `pack_type`
- `pack_size`
- `base_units_estimated`
- `gross_weight_kg`
- `net_weight_kg`
- `line_value_gbp`
- `country_code`
- `line_type`
- `confidence`

## Summaries

- `line_count_total`
- `line_count_products`
- `line_count_charges`
- `gross_weight_sum_kg`
- `net_weight_sum_kg`
- `line_value_sum_gbp`
- `qty_by_uom[]`
- `by_country_code[]`
- `gross_minus_net_kg`
- `value_per_kg_gbp`
- `exception_flags[]`

## Validation severities

- `hard_fail` = should block auto-post
- `warning` = send to review unless policy says otherwise
- `info` = informational only
