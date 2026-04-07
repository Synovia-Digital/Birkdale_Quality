# Deployment Notes

## Inbound

The scaffold watches:

- `D:\Fusion_Hub\Birkdale`

The optional upstream extraction sidecar should be written beside the PDF using:

- `{stem}.aer.json`

Example:
- `scan_agnieszka.mikula_2026-02-23-15-04-49.pdf`
- `scan_agnieszka.mikula_2026-02-23-15-04-49.aer.json`

## Why sidecar

This keeps the extractor independent from the downstream controls. The extractor can be:
- AER
- OCR + vision
- external service
- manual correction tool

As long as it writes the sidecar contract, the queueing, normalization, summary, and validation layers remain stable.

## Historical baselines

Populate `reference/historical_summary_template.csv` once approved documents exist.
Matching keys are lowercase party names:

- `consignor_key`
- `consignee_key`
- `deliver_to_key`

## Important operating rules

- Do not merge Consignee and Deliver To.
- Do not sum mixed UOM quantities into one total.
- Do not derive package count from line UOM when the header package unit is pallet-based.
- Do not auto-post when consignor is unresolved.
