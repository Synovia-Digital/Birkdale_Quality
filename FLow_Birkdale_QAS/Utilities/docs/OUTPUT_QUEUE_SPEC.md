# Output Queue Specification

## 01_Received
One intake manifest per PDF discovered in the inbound folder.

## 02_Working
Per-document working folder containing:
- source PDF copy
- optional AER sidecar copy
- processing manifest

## 03_Extracted_JSON
Normalized downstream JSON.

## 04_Summaries
Computed summary JSON.

## 05_Validated
Bundle JSON for documents cleared for downstream posting.

## 06_Review
Bundle JSON for documents requiring human review.

## 07_Rejected
Bundle JSON for documents that failed early confidence or template gates.

## 08_Archive
Archive copy of each processed source PDF.

## 09_Logs
Operational logging output.

## 10_Metrics
Daily JSONL metrics appended per processed document.
