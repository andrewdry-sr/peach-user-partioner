# peach-user-partioner

Partitioner to store collect events in a dedicated bucket by event_type, timestamp and site-key

Also to convert json events to Parquet and store back to S3


For service documentation see [SERVICE_DOC.md](SERVICE_DOC.md)

# Generate requirements.txt
`uv` can be used to generate requirements file(s). Currently it's only for Parquet converter module. Example:

```bash
uv pip compile pyproject.toml -o requirements.txt
```

```bash
uv pip compile pyproject.toml --extra tests -o requirements_dev.txt
```

