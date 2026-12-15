ORACLE AND ITS AFFILIATES DO NOT PROVIDE ANY WARRANTY WHATSOEVER, EXPRESS OR IMPLIED, FOR ANY SOFTWARE, MATERIAL OR CONTENT OF ANY KIND CONTAINED OR PRODUCED WITHIN THIS REPOSITORY, AND IN PARTICULAR SPECIFICALLY DISCLAIM ANY AND ALL IMPLIED WARRANTIES OF TITLE, NON-INFRINGEMENT, MERCHANTABILITY, AND FITNESS FOR A PARTICULAR PURPOSE.  FURTHERMORE, ORACLE AND ITS AFFILIATES DO NOT REPRESENT THAT ANY CUSTOMARY SECURITY REVIEW HAS BEEN PERFORMED WITH RESPECT TO ANY SOFTWARE, MATERIAL OR CONTENT CONTAINED OR PRODUCED WITHIN THIS REPOSITORY.  IN ADDITION, AND WITHOUT LIMITING THE FOREGOING, THIRD PARTIES MAY HAVE POSTED SOFTWARE, MATERIAL OR CONTENT TO THIS REPOSITORY WITHOUT ANY REVIEW. USE AT YOUR OWN RISK.

# Textura DaaS GraphQL Export Sample

This Python sample shows developers and data integration teams how to export
paged Oracle Textura Data as a Service (DaaS) GraphQL results to JSON Lines
(JSONL). The exporter obtains and refreshes Oracle Identity Cloud Service
(IDCS) tokens, retries transient failures, and resumes interrupted exports.
It also supports concurrent requests and optional per-page profiling.

## Installation

1. From the repository root, create and activate a virtual environment with
   Python 3.10 or later, then install the sample and its dependencies.

   ```bash
   python3 -m venv .venv
   source .venv/bin/activate
   python -m pip install .
   ```

2. Set your Oracle IDCS client credentials and tenant token endpoint. Replace
   the example organization ID with your Textura organization ID. The example
   commands pass that value to the exporter using `--organization-id`.

   ```bash
   export DAAS_CLIENT_ID='your-client-id'
   export DAAS_CLIENT_SECRET='your-client-secret'
   export DAAS_ISSUER_URL='https://idcs-XXXX.identity.oraclecloud.com/oauth2/v1/token'
   export DAAS_ORGANIZATION_ID='12345'
   ```

3. Verify that the command is available.

   ```bash
   daas-graphql-json-export --help
   ```

## Documentation

Run `daas-graphql-json-export --help` for the full list of options. You can also
invoke the script with `python3 daas_graphql_json_export.py` from the repository
root after installing the dependencies.

### Configuration

The exporter accepts `--client-id` and `--client-secret` as alternatives to
`DAAS_CLIENT_ID` and `DAAS_CLIENT_SECRET`. Use `DAAS_SCOPE` and
`DAAS_GRAPHQL_URL` to override the default OAuth scope
(`texturadaas:read`) and GraphQL endpoint
(`https://textura-data.prod.construction.ocs.oraclecloud.com/api/graphql`).

### Output files

The exporter derives default filenames from the top-level GraphQL field. For a
`payment` query, it uses these names.

| File | Contents | Override |
| --- | --- | --- |
| `payment_export.jsonl` | One JSON object per top-level record, with `_page_number`, `_offset`, and `data` fields. | `--output` |
| `payment_export.state.json` | The last contiguous page written and any later pages already written, used to resume an interrupted export. | `--state-file` |
| `payment_export.profile.csv` | Per-page row counts, elapsed time, and memory usage when `--profile` is enabled. | `--profile-output` |
| `payment_export.log` | Request progress, retries, token refreshes, and resume activity. | `--log-file` |

### Resuming an export

Rerun the same command to resume from the saved checkpoint. Use `--overwrite`
to start fresh and replace the existing export, resume state, and profile CSV.
Use `--no-resume` to ignore saved state and start at the requested offset.
The exporter appends records when the output file already exists, so use a new
output path if you want to avoid duplicate records.

### Nested invoice lines

The [invoice query with line items](./input_queries/invoice_with_lines.txt)
requests up to 100 `invoiceLines` per invoice. When an invoice returns 100
lines, the exporter uses the `contractNumber` and `drawNumber` filters to fetch
additional lines for that invoice. If it cannot isolate the invoice, it fetches
additional lines for the full top-level page. The exporter finishes fetching
nested lines before writing the invoices.

## Examples

Run these commands from the repository root. The
[sample queries](./input_queries/) include payments, projects, invoices, and
other Textura records.

### Export payments

```bash
daas-graphql-json-export \
  --query-file input_queries/payment.txt \
  --organization-id "$DAAS_ORGANIZATION_ID"
```

### Export invoices with concurrent requests and profiling

```bash
daas-graphql-json-export \
  --query-file input_queries/invoice.txt \
  --organization-id "$DAAS_ORGANIZATION_ID" \
  --page-size 1000 \
  --concurrency 8 \
  --prefetch-pages 32 \
  --profile
```

### Export invoices with nested line items

```bash
daas-graphql-json-export \
  --query-file input_queries/invoice_with_lines.txt \
  --organization-id "$DAAS_ORGANIZATION_ID" \
  --concurrency 4 \
  --profile
```

## Help

For bugs or enhancement requests, file a GitHub issue using the instructions in
the [contribution guide](./CONTRIBUTING.md).

## Contributing

This project welcomes contributions from the community. Before submitting a pull
request, please [review our contribution guide](./CONTRIBUTING.md).

## Security

Please consult the [security guide](./SECURITY.md) for our responsible security
vulnerability disclosure process.

## License

Copyright (c) 2026 Oracle and/or its affiliates.

Released under the Universal Permissive License v1.0 as shown at
<https://oss.oracle.com/licenses/upl/>. See [LICENSE.txt](./LICENSE.txt) and
[THIRD_PARTY_LICENSES.txt](./THIRD_PARTY_LICENSES.txt).
