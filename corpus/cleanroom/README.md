# Clean-Room Fixtures

These files are first-party work of this repository under SPDX license `MIT`. They were written from public vendor documentation. No customer export and no third-party repository was copied, and every job, table and column name is invented or is a standard SAP name.

| Path | Format | Documentation |
| --- | --- | --- |
| `datastage_xml/parallel_transformer_jobs.xml` | DataStage `<DSExport>` XML | IBM InfoSphere DataStage and QualityStage Designer Client Guide, Parallel Job Developer Guide |
| `sap_atl/warehouse_dataflows.atl` | SAP Data Services `.atl` | SAP Data Services Reference Guide |
| `sap_atl/malformed_unterminated.atl` | `.atl` with an unterminated string | Same, broken on purpose |
| `sap_bw_xmi/bw_transformation_routines.xml` | OMG CWM in an XMI 1.2 document | OMG Common Warehouse Metamodel 1.1, SAP BW transformation and ABAP documentation |
| `unported_previews/sap_bex_formulas.jsonl` | SAP BEx formulas | SAP Help Portal, BEx Query Designer |
| `unported_previews/tableau_calculations.jsonl` | Tableau calculated fields | Tableau Desktop Help |
| `unported_previews/sas_expressions.jsonl` | SAS expressions | SAS 9.4 Functions and CALL Routines: Reference |

The container files show documented structure. They are not vendor exports, so they do not prove that an extractor reads every real export.

Each preview record has `expression`, `column_types`, `expected_sql` in DuckDB syntax, `semantics`, `edge_case` and `reference`. A record that aggregates twice also has `group_by`. No frontend compiles these languages yet.
